package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Meta é o registro de um objeto (ou de um item interno: balde, chave de
// acesso, envio em partes). Vence sempre a maior versão V.
type Meta struct {
	B     string            `json:"b"`
	K     string            `json:"k"`
	V     string            `json:"v"`
	Del   bool              `json:"del,omitempty"`
	Blob  string            `json:"blob,omitempty"`
	Tam   int64             `json:"tam,omitempty"`
	Sha   string            `json:"sha,omitempty"` // SHA-256 do conteúdo já cifrado
	Chave []byte            `json:"chave,omitempty"`
	ETag  string            `json:"etag,omitempty"`
	Tipo  string            `json:"tipo,omitempty"`
	H     map[string]string `json:"h,omitempty"`
	Soma  map[string]string `json:"soma,omitempty"`
	Envio string            `json:"envio,omitempty"`
	Etiq  map[string]string `json:"etiq,omitempty"` // etiquetas; nunca altere o mapa, troque-o
	Mod   int64             `json:"mod"`            // ms
	// Dados é o item interno. Em objeto, a trava com que nasceu (trava.go): um
	// servidor desatualizado repassa este campo, e perderia um novo.
	Dados json.RawMessage `json:"dados,omitempty"`
	// Versionamento (versoes.go). Ausentes nos objetos gravados sem ele.
	Vid   string `json:"vid,omitempty"`   // id da versão; "null" = gravado com o versionamento suspenso
	Seq   int64  `json:"seq,omitempty"`   // ordem de criação entre as versões, em nanossegundos
	Marca bool   `json:"marca,omitempty"` // marcador de exclusão
	VCop  string `json:"vcop,omitempty"`  // V da cópia em _versoes, quando difere da V do vigente
}

func (m *Meta) hora() time.Time { return time.UnixMilli(m.Mod).UTC() }

var (
	errSemEspaco  = errors.New("sem espaço em disco")
	errSemBlob    = errors.New("conteúdo ausente")
	bktMeta       = []byte("meta")
	bktBlobs      = []byte("blobs")
	bktEstado     = []byte("estado")
	bktPromessas  = []byte("promessas") // registro -> maior rodada prometida
	errNaoExiste  = errors.New("não existe")
	errIDInvalido = errors.New("identificador inválido")
)

// Armazem guarda os dados deste servidor: um índice (bbolt) e os arquivos.
type Armazem struct {
	dir      string
	db       *bolt.DB
	minLivre int64
	apagaJa  bool // servidor único: não precisa guardar marca de exclusão
	p        porao
	travas   [256]sync.RWMutex // por conteúdo; veja travaBlob
}

func abrirArmazem(dir string, minLivre int64, apagaJa bool) (*Armazem, error) {
	for _, d := range []string{"blobs", "tmp"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return nil, err
		}
	}
	// Restos de gravações interrompidas.
	if l, err := os.ReadDir(filepath.Join(dir, "tmp")); err == nil {
		defer func() {
			for _, e := range l {
				os.Remove(filepath.Join(dir, "tmp", e.Name()))
			}
		}()
	}
	db, err := bolt.Open(filepath.Join(dir, "indice.db"), 0o600, &bolt.Options{Timeout: 3 * time.Second, FreelistType: bolt.FreelistMapType})
	if err != nil {
		return nil, fmt.Errorf("abrindo o índice (há outro Paiol usando esta pasta?): %w", err)
	}
	db.MaxBatchDelay = 2 * time.Millisecond
	err = db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{bktMeta, bktBlobs, bktEstado, bktUso, bktFrios, bktPromessas} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &Armazem{dir: dir, db: db, minLivre: minLivre, apagaJa: apagaJa}, nil
}

func chaveIdx(b, k string) []byte { return []byte(b + "\x00" + k) }

func (a *Armazem) estado(nome string) (v []byte) {
	a.db.View(func(tx *bolt.Tx) error {
		v = append(v, tx.Bucket(bktEstado).Get([]byte(nome))...)
		return nil
	})
	return
}

func (a *Armazem) gravarEstado(nome string, v []byte) error {
	return a.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(bktEstado).Put([]byte(nome), v) })
}

func (a *Armazem) meta(b, k string) (m *Meta, err error) {
	err = a.db.View(func(tx *bolt.Tx) error {
		if v := tx.Bucket(bktMeta).Get(chaveIdx(b, k)); v != nil {
			m = &Meta{}
			return json.Unmarshal(v, m)
		}
		return nil
	})
	return
}

func (a *Armazem) versoes(ks [][2]string) ([]string, error) {
	r := make([]string, len(ks))
	err := a.db.View(func(tx *bolt.Tx) error {
		bk := tx.Bucket(bktMeta)
		for i, k := range ks {
			if v := bk.Get(chaveIdx(k[0], k[1])); v != nil {
				var m struct{ V string }
				if err := json.Unmarshal(v, &m); err != nil {
					return err
				}
				r[i] = m.V
			}
		}
		return nil
	})
	return r, err
}

// travaBlob impede que um conteúdo seja apagado enquanto um registro o adota.
// Quem segura uma destas travas não pega outra.
func (a *Armazem) travaBlob(id string) *sync.RWMutex {
	h := fnv.New32a()
	h.Write([]byte(id))
	return &a.travas[h.Sum32()%256]
}

// confirmar publica um registro. É idempotente e nunca troca um registro por
// outro mais antigo. Os de "junto", sem conteúdo, entram na mesma transação.
func (a *Armazem) confirmar(m *Meta, junto ...*Meta) error {
	apagar, recusado, err := a.confirmarIndice(append([]*Meta{m}, junto...))
	if err != nil {
		return err
	}
	for _, id := range apagar {
		a.apagarBlob(id)
	}
	return recusado
}

func (a *Armazem) confirmarIndice(ms []*Meta) (apagar []string, recusado, err error) {
	m := ms[0]
	if m.Blob != "" {
		// Da conferência do arquivo até o registro, ninguém pode apagá-lo.
		t := a.travaBlob(m.Blob)
		t.RLock()
		defer t.RUnlock()
		p, _, err := a.achar(m.Blob)
		if errors.Is(err, errIDInvalido) {
			return nil, nil, err
		}
		st, err := os.Stat(p)
		if err != nil || st.Size() != tamCifrado(m.Tam) {
			// Sem pedir o conteúdo do que a trava vai recusar.
			if err := a.db.View(func(tx *bolt.Tx) error { return a.conferirTrava(tx, m) }); err != nil {
				return nil, nil, err
			}
			return nil, nil, errSemBlob
		}
	}
	err = a.db.Batch(func(tx *bolt.Tx) error {
		apagar, recusado = nil, nil
		var mexidos []*Meta
		for _, x := range ms {
			l, rec, err := a.aplicar(tx, x)
			if err != nil {
				return err
			}
			mexidos = append(mexidos, l...)
			if rec != nil {
				recusado = rec
			}
		}
		for _, x := range mexidos {
			sobra, err := acertarDono(tx, x)
			if err != nil {
				return err
			}
			if sobra != "" {
				apagar = append(apagar, sobra)
			} else if x == m && m.Blob != "" && a.p.dir != "" {
				if _, frio, _ := a.achar(m.Blob); frio { // SSD cheio: foi direto ao porão
					if err := tx.Bucket(bktFrios).Put([]byte(m.Blob), numero(tamCifrado(m.Tam))); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	return apagar, recusado, err
}

// aplicar põe um registro no índice e devolve os que mudaram, cujo conteúdo
// pode ter trocado de dono. recusado é o motivo de ele não ter entrado.
func (a *Armazem) aplicar(tx *bolt.Tx, m *Meta) (mexidos []*Meta, recusado, err error) {
	if m.B == bTravas {
		if _, _, err = a.trocarRegistro(tx, m); err == nil {
			b, k := origem(m.B, m.K)
			mexidos, err = a.separarNula(tx, b, k)
		}
		return mexidos, nil, err
	}
	b, k := origem(m.B, m.K)
	if !interno(b) {
		if mexidos, err = a.separarNula(tx, b, k); err != nil {
			return nil, nil, err
		}
	}
	mexidos = append(mexidos, m)
	if err := a.conferirTrava(tx, m); errors.Is(err, errTravada) || errors.Is(err, errVersaoApagada) {
		return mexidos, err, nil
	} else if err != nil {
		return nil, nil, err
	}
	prot, err := protegida(tx, m)
	if err != nil {
		return nil, nil, err
	}
	if m.B != bVersoes && !m.Del && !interno(b) {
		// Uma versão apagada de vez não volta como vigente.
		x, err := lerIdx(tx, chaveIdx(bVersoes, chaveVersao(b, k, m.versaoS3())))
		if err != nil {
			return nil, nil, err
		}
		if x != nil && x.Del && m.seq() <= x.Seq {
			certa, err := x.exclusaoCerta(m.seq())
			if err != nil {
				return nil, nil, err
			}
			if !prot || certa {
				return mexidos, errVersaoApagada, nil
			}
		}
	}
	por := a.trocarRegistro
	if m.B == bVersoes && !m.Del {
		por = a.porVersao
	}
	x, entrou, err := por(tx, m)
	if err != nil {
		return nil, nil, err
	}
	mexidos = append(mexidos, x)
	// Quem gravou por cima pode não ter visto o objeto de antes do versionamento
	// que está aqui, ou que chega agora, atrasado.
	antigo := x
	atrasado := m.viraNula(x) || prot && m.Vid == "" && x != nil && x.Del && x.V > m.V
	if atrasado {
		antigo = m
	}
	if atrasado || x.viraNula(m) {
		if x, _, err = a.porVersao(tx, antigo.comoVersao()); err != nil {
			return nil, nil, err
		}
		mexidos = append(mexidos, x)
	}
	if m.B != bVersoes && m.Vid != "" {
		// Mesmo com o vigente já mais novo, a versão entra: de duas gravações
		// simultâneas, nenhuma se perde.
		if x, _, err = a.porVersao(tx, m.comoVersao()); err != nil {
			return nil, nil, err
		}
		mexidos = append(mexidos, x)
	}
	if m.B == bVersoes && m.Del && entrou {
		// Este servidor perdeu a troca do vigente; acertarVigente traz o novo.
		id := chaveIdx(b, k)
		if x, err = lerIdx(tx, id); err != nil {
			return nil, nil, err
		}
		if x.vivo() && x.versaoS3() == m.Vid && x.seq() <= m.Seq {
			if err := tx.Bucket(bktMeta).Delete(id); err != nil {
				return nil, nil, err
			}
			mexidos = append(mexidos, x)
		}
	}
	return mexidos, nil, nil
}

// respPromessa diz se o servidor aceitou a rodada V. Se não, V é a que ele já
// prometeu ou gravou, para a próxima tentativa passar dela. M é o que ele tem,
// mesmo quando recusa a promessa.
type respPromessa struct {
	OK bool   `json:"ok"`
	V  string `json:"v"`
	M  *Meta  `json:"m,omitempty"`
}

// prometer e aceitar são as duas fases de uma mudança que depende do valor
// anterior (veja Cluster.mudarRegistro). A promessa fica no disco: esquecê-la
// em uma queda deixaria passar uma gravação que já perdeu a vez.
func (a *Armazem) prometer(b, k, v string) (r respPromessa, err error) {
	err = a.db.Update(func(tx *bolt.Tx) error {
		id := chaveIdx(b, k)
		m, err := lerIdx(tx, id)
		if err != nil {
			return err
		}
		maior := string(tx.Bucket(bktPromessas).Get(id))
		if m != nil {
			maior = max(maior, m.V)
		}
		if v <= maior {
			r = respPromessa{V: maior, M: m}
			return nil
		}
		r = respPromessa{OK: true, V: v, M: m}
		return tx.Bucket(bktPromessas).Put(id, []byte(v))
	})
	return
}

func (a *Armazem) aceitar(m *Meta) (r respPromessa, err error) {
	if m.B == bVersoes || !interno(m.B) {
		return r, errors.New("este registro só entra por confirmar") // lá se confere a trava
	}
	err = a.db.Update(func(tx *bolt.Tx) error {
		id := chaveIdx(m.B, m.K)
		// A promessa é conferida mesmo se o registro já estiver aqui: o reparo
		// pode tê-lo trazido, e quem prometeu a outro não pode contar para este.
		if p := string(tx.Bucket(bktPromessas).Get(id)); p > m.V {
			r = respPromessa{V: p}
			return nil
		}
		ant, _, err := a.trocarRegistro(tx, m)
		if err != nil {
			return err
		}
		if ant != nil && ant.V > m.V {
			r = respPromessa{V: ant.V}
			return nil
		}
		r = respPromessa{OK: true, V: m.V}
		return tx.Bucket(bktPromessas).Delete(id) // daqui em diante, vale a V do registro
	})
	return
}

func lerIdx(tx *bolt.Tx, id []byte) (*Meta, error) {
	v := tx.Bucket(bktMeta).Get(id)
	if v == nil {
		return nil, nil
	}
	m := &Meta{}
	return m, json.Unmarshal(v, m)
}

// trocarRegistro põe m no índice, se não houver lá um igual ou mais novo.
// Devolve o que estava antes.
func (a *Armazem) trocarRegistro(tx *bolt.Tx, m *Meta) (ant *Meta, entrou bool, err error) {
	id := chaveIdx(m.B, m.K)
	if ant, err = lerIdx(tx, id); err != nil || ant != nil && ant.V >= m.V {
		return ant, false, err
	}
	if m.Del && a.apagaJa {
		return ant, true, tx.Bucket(bktMeta).Delete(id)
	}
	v, err := json.Marshal(m)
	if err != nil {
		return ant, false, err
	}
	return ant, true, tx.Bucket(bktMeta).Put(id, v)
}

// acertarDono aponta o conteúdo de x para um registro que ainda o use. O
// vigente e a cópia dele em _versoes dividem o mesmo conteúdo; a cópia tem
// preferência, porque fica quando o vigente muda. Se ninguém mais o usa, tira
// dos índices e devolve o id, para apagar depois da transação.
func acertarDono(tx *bolt.Tx, x *Meta) (sobra string, err error) {
	if x == nil || x.Blob == "" {
		return "", nil
	}
	b, k := origem(x.B, x.K)
	ids := [][]byte{chaveIdx(bVersoes, chaveVersao(b, k, x.versaoS3()))}
	if !interno(b) { // a "null" separada pode estar aqui com os dois nomes
		ids = append(ids, chaveIdx(bVersoes, chaveVersao(b, k, vidNulo)), chaveIdx(bVersoes, x.propria().K))
	}
	for _, id := range append(ids, chaveIdx(b, k)) {
		r, err := lerIdx(tx, id)
		if err != nil {
			return "", err
		}
		if r != nil && r.Blob == x.Blob {
			return "", tx.Bucket(bktBlobs).Put([]byte(x.Blob), id)
		}
	}
	return x.Blob, esquecerBlob(tx, x.Blob)
}

// descartar remove a cópia local se ela ainda estiver na versão dada.
func (a *Armazem) descartar(b, k, versao string) error {
	var apagar string
	err := a.db.Update(func(tx *bolt.Tx) error {
		bk := tx.Bucket(bktMeta)
		id := chaveIdx(b, k)
		v := bk.Get(id)
		if v == nil {
			return nil
		}
		var x Meta
		if err := json.Unmarshal(v, &x); err != nil || x.V != versao {
			return err
		}
		if segura, err := seguraTrava(tx, &x); err != nil || segura {
			return err
		}
		if err := bk.Delete(id); err != nil {
			return err
		}
		var err error
		apagar, err = acertarDono(tx, &x)
		return err
	})
	if err == nil && apagar != "" {
		a.apagarBlob(apagar)
	}
	return err
}

// listar devolve registros de um balde com o prefixo, a partir de "desde"
// (inclusive), em ordem. fim indica que não há mais nada depois.
func (a *Armazem) listar(b, prefixo, desde string, limite int) (r []*Meta, fim bool, err error) {
	if desde < prefixo {
		desde = prefixo
	}
	err = a.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bktMeta).Cursor()
		pre := chaveIdx(b, prefixo)
		for k, v := c.Seek(chaveIdx(b, desde)); k != nil && bytes.HasPrefix(k, pre); k, v = c.Next() {
			if len(r) >= limite {
				return nil
			}
			m := &Meta{}
			if err := json.Unmarshal(v, m); err != nil {
				return err
			}
			r = append(r, m)
		}
		fim = true
		return nil
	})
	return
}

// percorrer lê todos os registros locais em páginas, sem prender o índice.
func (a *Armazem) percorrer(pag int, f func([]*Meta) error) error {
	var de []byte
	for {
		var ms []*Meta
		var prox []byte
		err := a.db.View(func(tx *bolt.Tx) error {
			c := tx.Bucket(bktMeta).Cursor()
			k, v := c.Seek(de)
			for ; k != nil && len(ms) < pag; k, v = c.Next() {
				m := &Meta{}
				if err := json.Unmarshal(v, m); err != nil {
					return err
				}
				ms = append(ms, m)
			}
			prox = bytes.Clone(k)
			return nil
		})
		if err != nil {
			return err
		}
		if len(ms) > 0 {
			if err := f(ms); err != nil {
				return err
			}
		}
		if prox == nil {
			return nil
		}
		de = prox
	}
}

func (a *Armazem) caminho(id string) (string, error) {
	if len(id) != 32 || strings.Trim(id, "0123456789abcdef") != "" {
		return "", errIDInvalido
	}
	return filepath.Join(a.dir, "blobs", id[:2], id[2:4], id), nil
}

func (a *Armazem) disco() (livre, total int64) { return discoDe(a.dir) }

func discoDe(dir string) (livre, total int64) {
	var s syscall.Statfs_t
	if syscall.Statfs(dir, &s) != nil {
		return 0, 0
	}
	return int64(s.Bavail) * int64(s.Bsize), int64(s.Blocks) * int64(s.Bsize)
}

func sincronizarPasta(p string) error {
	d, err := os.Open(p)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// gravarBlob só torna o arquivo visível depois de estar inteiro no disco.
// Se shaEsperado for dado, conteúdo diferente é recusado.
func (a *Armazem) gravarBlob(id string, r io.Reader, shaEsperado string) (string, int64, error) {
	dest, err := a.caminho(id)
	if err != nil {
		return "", 0, err
	}
	raiz := a.dir
	if l, _ := a.disco(); l < a.minLivre {
		// Disco rápido cheio: melhor guardar no lento do que recusar.
		if l, _ := discoDe(a.p.dir); a.p.dir == "" || l < a.minLivre {
			return "", 0, errSemEspaco
		}
		raiz, dest = a.p.dir, caminhoEm(a.p.dir, id)
	}
	f, err := os.CreateTemp(filepath.Join(raiz, "tmp"), id)
	if err != nil {
		return "", 0, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	h := sha256.New()
	n, err := io.CopyBuffer(struct{ io.Writer }{io.MultiWriter(f, h)}, r, make([]byte, 256<<10))
	if err != nil {
		if errors.Is(err, syscall.ENOSPC) {
			err = errSemEspaco
		}
		return "", 0, err
	}
	soma := hex.EncodeToString(h.Sum(nil))
	if shaEsperado != "" && soma != shaEsperado {
		return "", 0, errCorrompido
	}
	if err := f.Sync(); err != nil {
		return "", 0, err
	}
	return soma, n, publicarArquivo(f.Name(), dest, raiz)
}

func (a *Armazem) abrirBlob(id string, de int64) (io.ReadCloser, error) {
	p, _, err := a.achar(id)
	if errors.Is(err, errIDInvalido) {
		return nil, err
	}
	f, err := os.Open(p)
	if errors.Is(err, fs.ErrNotExist) { // pode ter mudado de disco agora mesmo
		if p, _, err = a.achar(id); err == nil {
			f, err = os.Open(p)
		}
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errNaoExiste
	} else if err != nil {
		return nil, err
	}
	if _, err := f.Seek(de, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (a *Armazem) blobEmUso(id string) (usado bool, err error) {
	err = a.db.View(func(tx *bolt.Tx) error {
		usado = tx.Bucket(bktBlobs).Get([]byte(id)) != nil
		return nil
	})
	return
}

// apagarBlob remove um conteúdo, se nenhum registro o tiver adotado de novo.
func (a *Armazem) apagarBlob(id string) {
	p, err := a.caminho(id)
	if err != nil {
		return
	}
	t := a.travaBlob(id)
	t.Lock()
	defer t.Unlock()
	if usado, err := a.blobEmUso(id); err != nil || usado {
		return
	}
	os.Remove(p)
	if a.p.dir != "" {
		os.Remove(caminhoEm(a.p.dir, id))
	}
}

// limparOrfaos apaga arquivos que nenhum registro usa há mais de um dia.
func (a *Armazem) limparOrfaos() (n int) {
	n = a.limparOrfaosEm(a.dir)
	if a.p.dir != "" {
		n += a.limparOrfaosEm(a.p.dir)
	}
	return
}

func (a *Armazem) limparOrfaosEm(dir string) (n int) {
	filepath.WalkDir(filepath.Join(dir, "blobs"), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if i, err := d.Info(); err != nil || time.Since(i.ModTime()) < 24*time.Hour {
			return nil
		}
		t := a.travaBlob(d.Name())
		t.Lock()
		defer t.Unlock()
		i, err := os.Stat(p) // pode ter sido regravado antes da trava
		if err != nil || time.Since(i.ModTime()) < 24*time.Hour {
			return nil
		}
		if usado, err := a.blobEmUso(d.Name()); err == nil && !usado {
			os.Remove(p)
			n++
		}
		return nil
	})
	return
}
