package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Porão: segundo disco, maior e mais lento, para arquivos parados. Vem
// desligado. Quando ligado, o que passa dos dias escolhidos sem ser baixado
// desce para ele; o que for baixado volta para o disco rápido.
//
// Isso é assunto de cada servidor: o endereço, o nome e o registro do arquivo
// não mudam, só o lugar onde os bytes estão.

var (
	bktUso   = []byte("uso")   // blob -> hora do último uso
	bktFrios = []byte("frios") // blob -> bytes, só dos que estão no porão
)

type porao struct {
	dir      string // vazio: não há segundo disco
	min      int64  // arquivos menores ficam sempre no disco rápido
	mu       sync.Mutex
	usos     map[string]int64
	mexe     map[string]bool
	subir    chan pedidoSubir
	ritmo    int64        // teto da descida, em bytes por segundo
	lendo    atomic.Int64 // downloads saindo do porão agora
	usuarios func() int   // pedidos de clientes em andamento
	soma     cache[[2]int64]
}

type pedidoSubir struct{ id string }

func numero(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }
func deNumero(b []byte) int64 {
	if len(b) != 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(b))
}

// prepararPorao confere se o disco do porão é mesmo o que este Paiol usava.
// Um HD que não montou parece uma pasta vazia; seguir assim daria a impressão
// de que os arquivos sumiram.
func (a *Armazem) prepararPorao(dir string, min int64) error {
	a.p.usos, a.p.mexe = map[string]int64{}, map[string]bool{}
	a.p.subir = make(chan pedidoSubir, 256)
	a.p.min, a.p.ritmo = min, 50<<20
	if len(a.estado("uso_desde")) == 0 {
		if err := a.gravarEstado("uso_desde", numero(time.Now().Unix())); err != nil {
			return err
		}
	}
	id := string(a.estado("porao"))
	if dir == "" {
		if n, _ := a.frios(); n > 0 {
			return fmt.Errorf("há %d arquivos no porão, mas PAIOL_PORAO não está definido. Para deixar de usá-lo, volte a configuração e rode antes: paiol porao esvaziar", n)
		}
		return nil
	}
	marca := filepath.Join(dir, "paiol-porao")
	b, err := os.ReadFile(marca)
	if n, _ := a.frios(); id != "" && string(b) != id && n > 0 {
		return fmt.Errorf("o disco do porão (%s) não é o que este Paiol usava. O HD está montado?", dir)
	}
	if err == nil && string(b) != id {
		return fmt.Errorf("a pasta %s já é o porão de outro Paiol", dir)
	}
	if err != nil || string(b) != id {
		id = hexAleatorio(16)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(marca, []byte(id), 0o600); err != nil {
			return fmt.Errorf("sem permissão para gravar no porão: %w", err)
		}
		if err := a.gravarEstado("porao", []byte(id)); err != nil {
			return err
		}
	}
	for _, d := range []string{"blobs", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return err
		}
	}
	if l, err := os.ReadDir(filepath.Join(dir, "tmp")); err == nil {
		for _, e := range l {
			os.Remove(filepath.Join(dir, "tmp", e.Name()))
		}
	}
	a.p.dir = dir
	return nil
}

func caminhoEm(dir, id string) string { return filepath.Join(dir, "blobs", id[:2], id[2:4], id) }

// achar diz onde está o conteúdo. O disco rápido tem preferência.
func (a *Armazem) achar(id string) (p string, frio bool, err error) {
	if p, err = a.caminho(id); err != nil {
		return
	}
	if _, err = os.Stat(p); err == nil || a.p.dir == "" {
		return
	}
	f := caminhoEm(a.p.dir, id)
	if _, e := os.Stat(f); e == nil {
		return f, true, nil
	}
	return
}

func (a *Armazem) frios() (n, bytes int64) {
	a.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bktFrios).ForEach(func(_, v []byte) error {
			n++
			bytes += deNumero(v)
			return nil
		})
	})
	return
}

// friosCache evita somar o índice inteiro a cada consulta de saúde.
func (a *Armazem) friosCache() (n, bytes int64) {
	if x, ok := a.p.soma.pegar(""); ok {
		return x[0], x[1]
	}
	n, bytes = a.frios()
	a.p.soma.ttl = 2 * time.Second
	a.p.soma.por("", [2]int64{n, bytes})
	return
}

// trocarCopia remove do porão uma cópia danificada que acaba de ser refeita
// no disco rápido.
func (a *Armazem) trocarCopia(id string) {
	trava := a.travaBlob(id)
	trava.Lock()
	defer trava.Unlock()
	if p, frio, err := a.achar(id); a.p.dir == "" || err != nil || frio || p == "" {
		return
	}
	if a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(bktFrios).Delete([]byte(id)) }) == nil {
		os.Remove(caminhoEm(a.p.dir, id))
	}
}

// esquecerBlob tira o conteúdo de todos os índices.
func esquecerBlob(tx *bolt.Tx, id string) error {
	for _, b := range [][]byte{bktBlobs, bktUso, bktFrios} {
		if err := tx.Bucket(b).Delete([]byte(id)); err != nil {
			return err
		}
	}
	return nil
}

// abrirUso abre para um download de verdade: anota o uso e, se o arquivo
// estiver no porão, pede a volta dele. Vistoria e reparo não contam.
func (a *Armazem) abrirUso(id string, de int64) (io.ReadCloser, error) {
	r, err := a.abrirBlob(id, de)
	if err != nil {
		return nil, err
	}
	a.p.mu.Lock()
	a.p.usos[id] = time.Now().Unix()
	a.p.mu.Unlock()
	if a.p.dir != "" {
		if _, frio, err := a.achar(id); err == nil && frio {
			a.p.lendo.Add(1)
			return &leituraFria{ReadCloser: r, a: a, id: id}, nil
		}
	}
	return r, nil
}

// leituraFria pede a volta ao disco rápido só quando o download termina: copiar
// ao mesmo tempo faria a cabeça do HD disputar com quem está baixando.
type leituraFria struct {
	io.ReadCloser
	a   *Armazem
	id  string
	fim sync.Once
}

func (l *leituraFria) Close() error {
	l.fim.Do(func() {
		l.a.p.lendo.Add(-1)
		select {
		case l.a.p.subir <- pedidoSubir{id: l.id}:
		default: // fila cheia: sobe no próximo uso
		}
	})
	return l.ReadCloser.Close()
}

// copiarManso copia dando passagem aos usuários. Depois de cada pedaço,
// descansa em proporção ao tempo que o disco levou: disco ocupado responde
// devagar, então a cópia recua sozinha. Com gente usando, recua ainda mais.
func (a *Armazem) copiarManso(w io.Writer, r io.Reader, arqs ...*os.File) (int64, error) {
	buf := make([]byte, 1<<20)
	var n, solto int64
	for {
		ini := time.Now()
		k, err := io.ReadFull(r, buf)
		if k > 0 {
			if _, e := w.Write(buf[:k]); e != nil {
				return n, e
			}
			n += int64(k)
		}
		fim := err == io.EOF || err == io.ErrUnexpectedEOF
		if err != nil && !fim {
			return n, err
		}
		if n-solto >= 8<<20 || fim {
			for _, f := range arqs {
				f.Sync() // grava aos poucos, em vez de tudo de uma vez no fim
				soltarCache(f, solto, n-solto)
			}
			solto = n
		}
		if fim {
			return n, nil
		}
		gasto := time.Since(ini)
		pausa := gasto
		if a.p.usuarios != nil && a.p.usuarios() > 0 {
			pausa = 3 * gasto
		}
		if a.p.ritmo > 0 {
			pausa = max(pausa, time.Duration(float64(k)/float64(a.p.ritmo)*float64(time.Second))-gasto)
		}
		time.Sleep(min(pausa, time.Second))
	}
}

func (a *Armazem) salvarUsos() error {
	a.p.mu.Lock()
	us := a.p.usos
	a.p.usos = map[string]int64{}
	a.p.mu.Unlock()
	if len(us) == 0 {
		return nil
	}
	return a.db.Update(func(tx *bolt.Tx) error {
		for id, t := range us {
			if tx.Bucket(bktBlobs).Get([]byte(id)) == nil {
				continue
			}
			if err := tx.Bucket(bktUso).Put([]byte(id), numero(t)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (a *Armazem) ultimoUso(m *Meta) time.Time {
	t := max(m.Mod/1000, deNumero(a.estado("uso_desde")))
	a.db.View(func(tx *bolt.Tx) error {
		t = max(t, deNumero(tx.Bucket(bktUso).Get([]byte(m.Blob))))
		return nil
	})
	a.p.mu.Lock()
	t = max(t, a.p.usos[m.Blob])
	a.p.mu.Unlock()
	return time.Unix(t, 0)
}

var errOcupado = errors.New("arquivo já está sendo movido")

// mover leva o conteúdo de um disco para o outro. O original só é apagado
// depois que a cópia está inteira no disco e foi relida e conferida.
func (a *Armazem) mover(id string, descer bool) (movido bool, err error) {
	a.p.mu.Lock()
	if a.p.mexe[id] {
		a.p.mu.Unlock()
		return false, errOcupado
	}
	a.p.mexe[id] = true
	a.p.mu.Unlock()
	defer func() { a.p.mu.Lock(); delete(a.p.mexe, id); a.p.mu.Unlock() }()

	quente, err := a.caminho(id)
	if err != nil {
		return false, err
	}
	frio := caminhoEm(a.p.dir, id)
	de, para, dirPara := frio, quente, a.dir
	if descer {
		de, para, dirPara = quente, frio, a.p.dir
	}
	m, err := a.donoDoBlob(id)
	if err != nil || m == nil {
		return false, err
	}
	st, err := os.Stat(de)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil // já está do outro lado
		}
		return false, err
	}
	livre, total := discoDe(dirPara)
	folga := a.minLivre
	if !descer {
		folga = max(folga, total/20) // a volta nunca lota o disco rápido
	}
	if livre-st.Size() < folga {
		return false, errSemEspaco
	}
	f, err := os.Open(de)
	if err != nil {
		return false, err
	}
	defer f.Close()
	t, err := os.CreateTemp(filepath.Join(dirPara, "tmp"), id)
	if err != nil {
		return false, err
	}
	defer os.Remove(t.Name())
	defer t.Close()
	if _, err := a.copiarManso(t, f, t, f); err != nil {
		return false, err
	}
	if err := t.Sync(); err != nil {
		return false, err
	}
	if _, err := t.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	h := sha256.New()
	// O cache foi solto acima, então isto relê do disco de verdade.
	if _, err := a.copiarManso(h, t, t); err != nil {
		return false, err
	}
	if hex.EncodeToString(h.Sum(nil)) != m.Sha {
		return false, errCorrompido
	}
	// Daqui ao fim, o conteúdo não pode ser adotado nem apagado por outro.
	trava := a.travaBlob(id)
	trava.Lock()
	defer trava.Unlock()
	if err := publicarArquivo(t.Name(), para, dirPara); err != nil {
		return false, err
	}
	// O arquivo pode ter sido apagado ou trocado durante a cópia.
	usado := false
	err = a.db.Update(func(tx *bolt.Tx) error {
		usado = tx.Bucket(bktBlobs).Get([]byte(id)) != nil
		if !usado {
			return nil
		}
		if descer {
			return tx.Bucket(bktFrios).Put([]byte(id), numero(st.Size()))
		}
		return tx.Bucket(bktFrios).Delete([]byte(id))
	})
	if err != nil {
		return false, err
	}
	if !usado {
		os.Remove(para)
	}
	os.Remove(de)
	return usado, nil
}

func (a *Armazem) donoDoBlob(id string) (m *Meta, err error) {
	err = a.db.View(func(tx *bolt.Tx) error {
		k := tx.Bucket(bktBlobs).Get([]byte(id))
		if k == nil {
			return nil
		}
		v := tx.Bucket(bktMeta).Get(k)
		if v == nil {
			return nil
		}
		m = &Meta{}
		if err := json.Unmarshal(v, m); err != nil {
			return err
		}
		if m.Blob != id {
			m = nil
		}
		return nil
	})
	return
}

// publicarArquivo põe um arquivo pronto no lugar definitivo, de forma durável.
func publicarArquivo(tmp, dest, raiz string) error {
	pasta := filepath.Dir(dest)
	if _, err := os.Stat(pasta); err != nil {
		if err := os.MkdirAll(pasta, 0o700); err != nil {
			return err
		}
		sincronizarPasta(filepath.Dir(pasta))
		sincronizarPasta(filepath.Join(raiz, "blobs"))
	}
	if err := os.Rename(tmp, dest); err != nil {
		return err
	}
	return sincronizarPasta(pasta)
}

// ---------- rotina ----------

// poraoSempre marca o balde que mora no disco lento: desce sem esperar e não volta.
const poraoSempre = -1

// diasPorao devolve quantos dias sem uso o balde espera; 0 é desligado.
func (s *Servidor) diasPorao(ctx context.Context, balde string) float64 {
	if balde == "" || balde[0] == '_' {
		return 0
	}
	b, err := s.balde(ctx, balde)
	if err != nil {
		return 0
	}
	if b.Porao != nil {
		return *b.Porao
	}
	return s.cfg.PoraoDias
}

// descerParados percorre os arquivos deste servidor e desce os parados.
func (s *Servidor) descerParados(ctx context.Context) (n int, bytes int64, err error) {
	a := s.c.arm
	if a.p.dir == "" || s.esvaziando.Load() || !s.varrendo.TryLock() {
		return
	}
	defer s.varrendo.Unlock()
	err = a.percorrer(200, func(ms []*Meta) error {
		for _, m := range ms {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if m.Blob == "" || m.Tam < a.p.min {
				continue
			}
			b, k := origem(m.B, m.K)
			dias := s.diasPorao(ctx, b)
			if dias == 0 || dias > 0 && time.Since(a.ultimoUso(m)) < time.Duration(dias*24*float64(time.Hour)) {
				continue
			}
			if q, _ := a.caminho(m.Blob); q != "" {
				if _, e := os.Stat(q); e != nil {
					continue
				}
			}
			ok, e := a.mover(m.Blob, true)
			if errors.Is(e, errSemEspaco) {
				return errors.New("o disco do porão está cheio")
			}
			if e != nil && !errors.Is(e, errOcupado) {
				slog.Warn("arquivo não desceu ao porão", "balde", b, "objeto", k, "erro", e)
			}
			if ok {
				n++
				bytes += m.Tam
			}
		}
		return nil
	})
	return
}

// esvaziarPorao traz tudo de volta, para poder retirar o segundo disco.
func (s *Servidor) esvaziarPorao(ctx context.Context) error {
	a := s.c.arm
	if a.p.dir == "" {
		return &Erro{"InvalidRequest", "Este servidor não tem porão.", 400}
	}
	s.esvaziando.Store(true)
	s.varrendo.Lock()
	defer s.varrendo.Unlock()
	var ids []string
	a.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bktFrios).ForEach(func(k, _ []byte) error { ids = append(ids, string(k)); return nil })
	})
	for _, id := range ids {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := a.mover(id, false); errors.Is(err, errSemEspaco) {
			return &Erro{"InsufficientStorage", "O disco rápido não tem espaço para receber tudo de volta.", 507}
		} else if err != nil && !errors.Is(err, errOcupado) {
			slog.Error("arquivo não saiu do porão", "id", id, "erro", err)
		}
	}
	if n, _ := a.frios(); n > 0 {
		return &Erro{"InternalError", fmt.Sprintf("%d arquivos não puderam sair do porão. Veja os registros e tente de novo antes de retirar o disco.", n), 500}
	}
	return nil
}

func (s *Servidor) rotinaPorao(ctx context.Context) {
	a := s.c.arm
	a.p.usuarios = func() int { return len(s.vagas) }
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Minute):
				if err := a.salvarUsos(); err != nil {
					slog.Warn("registro de uso não gravado", "erro", err)
				}
			}
		}
	}()
	if a.p.dir == "" {
		return
	}
	go func() { // volta dos arquivos usados, um de cada vez
		for {
			select {
			case <-ctx.Done():
				return
			case p := <-a.p.subir:
				for i := 0; i < 60 && a.p.lendo.Load() > 0 && ctx.Err() == nil; i++ {
					time.Sleep(time.Second) // espera o HD ficar livre, até um minuto
				}
				m, err := a.donoDoBlob(p.id)
				if err != nil || m == nil {
					continue
				}
				if b, _ := origem(m.B, m.K); s.diasPorao(ctx, b) == poraoSempre {
					continue
				}
				if _, err := a.mover(p.id, false); err != nil && !errors.Is(err, errOcupado) && !errors.Is(err, errSemEspaco) {
					slog.Warn("arquivo não voltou do porão", "id", p.id, "erro", err)
				}
			}
		}
	}()
	go func() { // descida diária
		for {
			agora := time.Now()
			ult, _ := strconv.ParseInt(string(a.estado("descida")), 10, 64)
			desde := agora.Sub(time.Unix(ult, 0))
			if (agora.Hour() == s.cfg.PoraoHora && desde > 2*time.Hour) || (ult > 0 && desde > 36*time.Hour) {
				a.gravarEstado("descida", []byte(strconv.FormatInt(agora.Unix(), 10)))
				n, b, err := s.descerParados(ctx)
				if n > 0 || err != nil {
					slog.Info("descida ao porão", "arquivos", n, "bytes", b, "erro", fmt.Sprint(err))
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Minute):
			}
		}
	}()
}
