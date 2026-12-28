package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

type noTeste struct {
	*Servidor
	fora atomic.Bool
	// filtro, se houver, atende o pedido interno no lugar do servidor quando devolve true.
	filtro atomic.Pointer[func(w http.ResponseWriter, r *http.Request) bool]
	// envio, se houver, fica no caminho dos pedidos que este servidor faz aos outros.
	envio atomic.Pointer[func(r *http.Request, seguir http.RoundTripper) (*http.Response, error)]
}

type transporte struct {
	n *noTeste
	http.RoundTripper
}

func (x transporte) RoundTrip(r *http.Request) (*http.Response, error) {
	if f := x.n.envio.Load(); f != nil {
		return (*f)(r, x.RoundTripper)
	}
	return x.RoundTripper.RoundTrip(r)
}

// subirTeste cria n servidores de verdade, em pastas temporárias, com o balde "bal".
func subirTeste(t *testing.T, n, copias int) []*noTeste {
	t.Helper()
	nos := make([]*noTeste, n)
	urls := []string{"local"}
	if n > 1 {
		urls = nil
		for i := range nos {
			nos[i] = &noTeste{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if nos[i].fora.Load() {
					http.Error(w, "fora do ar", 500)
					return
				}
				if f := nos[i].filtro.Load(); f != nil && (*f)(w, r) {
					return
				}
				nos[i].c.manipuladorInterno().ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			urls = append(urls, srv.URL)
		}
	} else {
		nos[0] = &noTeste{}
	}
	for i := range nos {
		s, err := montar(&Config{Dados: t.TempDir(), Mestra: make([]byte, 32), Servidores: urls, Eu: urls[i], Copias: copias, MaxPedidos: 100})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.c.arm.db.Close() })
		s.c.http.Transport = transporte{nos[i], s.c.http.Transport}
		s.c.distribuido.Store(true) // começaram todos juntos, vazios
		nos[i].Servidor = s
	}
	if err := nos[0].criarBaldeNome(context.Background(), "bal"); err != nil {
		t.Fatal(err)
	}
	return nos
}

func versionar(t *testing.T, nos []*noTeste, estado string) {
	t.Helper()
	if err := nos[0].mudarBalde(context.Background(), "bal", func(b *Balde) { b.Versoes = estado }, nil, 0); err != nil {
		t.Fatal(err)
	}
	for _, n := range nos {
		n.baldes.tirar("bal")
	}
}

func (n *noTeste) por(t *testing.T, k, texto string) string {
	t.Helper()
	m := &Meta{B: "bal", K: k}
	if err := n.c.gravar(context.Background(), m, strings.NewReader(texto), int64(len(texto)), nil); err != nil {
		t.Fatal("gravar", k, err)
	}
	return m.Vid
}

func (n *noTeste) apagar(t *testing.T, k, vid string) *Meta {
	t.Helper()
	m, err := n.apagarObjeto(context.Background(), "bal", k, vid, false)
	if err != nil {
		t.Fatal("apagar", k, vid, err)
	}
	return m
}

// le devolve o conteúdo, ou o código do erro.
func (n *noTeste) le(k, vid string) string {
	ctx := context.Background()
	m, err := n.lerObjeto(ctx, "bal", k, vid)
	if err != nil {
		return paraErro(err).Cod
	}
	l, err := n.c.abrir(ctx, m, 0, m.Tam)
	if errors.Is(err, errQuorum) {
		return paraErro(err).Cod
	} else if err != nil {
		return "ERRO " + err.Error()
	}
	defer l.Close()
	b, err := io.ReadAll(l)
	if err != nil {
		return "ERRO " + err.Error()
	}
	return string(b)
}

func espera(t *testing.T, tem, quer string) {
	t.Helper()
	if tem != quer {
		t.Fatalf("veio %q, esperava %q", tem, quer)
	}
}

// lista devolve "chave/versão", com "*" na vigente e "-" nos marcadores.
func (n *noTeste) lista(t *testing.T, prefixo, delim, deK, deV string, lim int) (r []string, ultK, ultV string) {
	t.Helper()
	err := n.c.listarVersoes(context.Background(), "bal", prefixo, delim, deK, deV, func(p string, m *Meta, atual bool) bool {
		if len(r) == lim {
			return true
		}
		if m == nil {
			r, ultK, ultV = append(r, p), p, ""
			return false
		}
		x := m.K + " " + m.versaoS3()
		if atual {
			x += "*"
		}
		if m.Marca {
			x += "-"
		}
		r, ultK, ultV = append(r, x), m.K, m.versaoS3()
		return false
	})
	if err != nil {
		t.Fatal(err)
	}
	return
}

func arquivos(a *Armazem) (r []string) {
	for _, d := range []string{a.dir, a.p.dir} {
		if d != "" {
			filepath.WalkDir(filepath.Join(d, "blobs"), func(_ string, e fs.DirEntry, err error) error {
				if err == nil && !e.IsDir() {
					r = append(r, e.Name())
				}
				return nil
			})
		}
	}
	slices.Sort(r)
	return
}

// integro confere que todo registro vivo tem conteúdo bom e com dono certo, e
// que não sobrou arquivo sem registro.
func integro(t *testing.T, nos []*noTeste) {
	t.Helper()
	for i, n := range nos {
		a := n.c.arm
		usados := map[string]bool{}
		a.percorrer(100, func(ms []*Meta) error {
			for _, m := range ms {
				if m.Del || m.Blob == "" {
					continue
				}
				usados[m.Blob] = true
				d, err := a.donoDoBlob(m.Blob)
				if err != nil || d == nil {
					t.Errorf("servidor %d: %q sem dono do conteúdo", i, m.B+"/"+m.K)
				} else if m.Vid != "" && d.B != bVersoes {
					t.Errorf("servidor %d: %q: o dono deveria ser a versão", i, m.K)
				}
			}
			return nil
		})
		if x := arquivos(a); len(x) != len(usados) {
			t.Errorf("servidor %d: %d arquivos para %d conteúdos em uso", i, len(x), len(usados))
		}
		if ruins, _ := n.c.vistoriar(context.Background()); ruins != 0 {
			t.Errorf("servidor %d: vistoria achou %d arquivos ruins", i, ruins)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func repararTodos(t *testing.T, nos []*noTeste) {
	t.Helper()
	for range 10 {
		n, ok := 0, true
		for _, x := range nos {
			e, c := x.c.reparar(context.Background())
			n, ok = n+e, ok && c
		}
		if n == 0 && ok {
			return
		}
	}
	t.Fatal("o reparo não termina")
}

// emAmbos roda o teste com um servidor e em cluster.
func emAmbos(t *testing.T, f func(t *testing.T, nos []*noTeste)) {
	t.Run("um", func(t *testing.T) { f(t, subirTeste(t, 1, 1)) })
	t.Run("cluster", func(t *testing.T) { f(t, subirTeste(t, 4, 3)) })
}

func TestVigenteAtrasado(t *testing.T) {
	a := subirTeste(t, 1, 1)[0].c.arm
	nova := func(v, blob string) *Meta {
		sha, _, err := a.gravarBlob(blob, bytes.NewReader(make([]byte, tamCifrado(5))), "")
		if err != nil {
			t.Fatal(err)
		}
		m := &Meta{B: "bal", K: "k", V: v, Blob: blob, Tam: 5, Sha: sha}
		m.numerar(versAtivo)
		return m
	}
	b1, b2 := strings.Repeat("1", 32), strings.Repeat("2", 32)
	v1, v2 := nova(fmt.Sprintf("%020d-aa", 1), b1), nova(fmt.Sprintf("%020d-aa", 2), b2)
	// A cópia da 1 chega, depois a 2 inteira, e só então o vigente da 1.
	for _, m := range []*Meta{v1.comoVersao(), v2, v1, v1.comoVersao(), v2.comoVersao()} {
		if err := a.confirmar(m); err != nil {
			t.Fatal(err)
		}
	}
	if m, _ := a.meta("bal", "k"); m.Vid != v2.Vid {
		t.Fatal("o atrasado virou vigente")
	}
	for _, v := range []*Meta{v1, v2} {
		d, err := a.donoDoBlob(v.Blob)
		if err != nil || d == nil || d.B != bVersoes || d.Vid != v.Vid {
			t.Fatal("dono errado", d, err)
		}
		if _, err := a.abrirBlob(v.Blob, 0); err != nil {
			t.Fatal(err)
		}
	}
	// Descartar o vigente (mudança de servidor) não leva o conteúdo da versão.
	if err := a.descartar("bal", "k", v2.V); err != nil {
		t.Fatal(err)
	}
	if len(arquivos(a)) != 2 {
		t.Fatal("conteúdo de versão apagado")
	}
	if err := a.descartar(bVersoes, chaveVersao("bal", "k", v2.Vid), v2.V); err != nil || len(arquivos(a)) != 1 {
		t.Fatal("conteúdo sem uso ficou", err)
	}
}

// A exclusão definitiva chega antes da troca do vigente, e um vigente antigo chega depois.
func TestVersaoApagadaNaoVolta(t *testing.T) {
	a := subirTeste(t, 3, 3)[0].c.arm // em cluster, a marca de exclusão fica
	m := &Meta{B: "bal", K: "k", V: fmt.Sprintf("%020d-aa", 5)}
	m.numerar(versAtivo)
	if err := a.confirmar(m); err != nil {
		t.Fatal(err)
	}
	c := m.comoVersao()
	morta := &Meta{B: c.B, K: c.K, V: versaoTroca(c.V), Vid: c.Vid, Seq: c.Seq, Del: true}
	if err := a.confirmar(morta); err != nil {
		t.Fatal(err)
	}
	if x, _ := a.meta("bal", "k"); x != nil {
		t.Fatal("o vigente aponta para uma versão apagada")
	}
	m.V = versaoAjuste(m.V)
	if err := a.confirmar(m); !errors.Is(err, errVersaoApagada) {
		t.Fatal("versão apagada voltou", err)
	}
	if x, _ := a.meta(c.B, c.K); !x.Del {
		t.Fatal("a cópia voltou")
	}
}

func TestGravacoesSimultaneas(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		nos[0].por(t, "k", "antigo")
		versionar(t, nos, versAtivo)
		var mu sync.Mutex
		vids := map[string]string{}
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				m, s := &Meta{B: "bal", K: "k"}, fmt.Sprint("texto", i)
				if err := nos[i%len(nos)].c.gravar(context.Background(), m, strings.NewReader(s), int64(len(s)), nil); err != nil {
					t.Error(err)
				}
				mu.Lock()
				vids[m.Vid] = s
				mu.Unlock()
			}()
		}
		wg.Wait()
		repararTodos(t, nos)
		l, _, _ := nos[0].lista(t, "", "", "", "", 100)
		if len(vids) != 16 || len(l) != 17 || !strings.HasSuffix(l[0], "*") || l[16] != "k null" {
			t.Fatal(len(vids), l)
		}
		for v, s := range vids {
			espera(t, nos[len(nos)-1].le("k", v), s)
		}
		espera(t, nos[0].le("k", vidNulo), "antigo")
		espera(t, nos[0].le("k", ""), vids[strings.Trim(l[0][2:], "*")])
		integro(t, nos)
	})
}

func TestApagarVersoes(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		a, z := nos[0], nos[len(nos)-1]
		versionar(t, nos, versAtivo)
		v1, v2, v3 := a.por(t, "k", "um"), z.por(t, "k", "dois"), a.por(t, "k", "tres")
		z.apagar(t, "k", v3)
		espera(t, a.le("k", ""), "dois")
		espera(t, a.le("k", v3), "NoSuchVersion")
		mk := a.apagar(t, "k", "")
		if !mk.Marca || !reVid.MatchString(mk.Vid) {
			t.Fatal(mk)
		}
		espera(t, z.le("k", ""), "NoSuchKey")
		espera(t, z.le("k", mk.Vid), "MethodNotAllowed")
		espera(t, z.le("k", v2), "dois")
		if err := a.removerBalde(context.Background(), "bal"); !errors.Is(err, eBaldeCheio) {
			t.Fatal("removeu balde com versões", err)
		}
		if m := z.apagar(t, "k", mk.Vid); !m.Marca {
			t.Fatal(m)
		}
		espera(t, a.le("k", ""), "dois") // tirar o marcador desfaz a exclusão
		a.apagar(t, "k", v1)
		espera(t, a.le("k", ""), "dois")
		if m := a.apagar(t, "k", v1); m != nil {
			t.Fatal("apagou duas vezes")
		}
		a.apagar(t, "k", v2)
		espera(t, z.le("k", ""), "NoSuchKey")
		if l, _, _ := z.lista(t, "", "", "", "", 9); len(l) != 0 {
			t.Fatal(l)
		}
		repararTodos(t, nos)
		integro(t, nos)
		if err := a.removerBalde(context.Background(), "bal"); err != nil {
			t.Fatal(err)
		}
	})
}

func TestObjetoAntigoViraNull(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		a, z := nos[0], nos[len(nos)-1]
		for _, k := range []string{"k", "marcado", "direto"} {
			a.por(t, k, "antigo")
		}
		versionar(t, nos, versAtivo)
		espera(t, a.le("k", vidNulo), "antigo")
		v := z.por(t, "k", "novo")
		z.apagar(t, "marcado", "")
		espera(t, a.le("k", ""), "novo")
		espera(t, a.le("k", vidNulo), "antigo")
		espera(t, a.le("marcado", vidNulo), "antigo")
		integro(t, nos)
		a.apagar(t, "k", v)
		espera(t, z.le("k", ""), "antigo")
		z.apagar(t, "k", vidNulo)
		espera(t, a.le("k", ""), "NoSuchKey")
		a.apagar(t, "direto", vidNulo) // nunca teve cópia em _versoes
		espera(t, z.le("direto", ""), "NoSuchKey")
		repararTodos(t, nos)
		espera(t, z.le("k", vidNulo), "NoSuchVersion")
		integro(t, nos)
	})
}

func TestSuspenso(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		a, z := nos[0], nos[len(nos)-1]
		versionar(t, nos, versAtivo)
		v := a.por(t, "k", "um")
		versionar(t, nos, versSuspenso)
		espera(t, a.por(t, "k", "s1"), vidNulo)
		espera(t, z.por(t, "k", "s2"), vidNulo)
		espera(t, a.le("k", ""), "s2")
		espera(t, a.le("k", v), "um")
		a.por(t, "so", "x")
		if l, _, _ := a.lista(t, "so", "", "", "", 9); !slices.Equal(l, []string{"so null*"}) {
			t.Fatal(l)
		}
		a.apagar(t, "so", vidNulo)
		if l, _, _ := a.lista(t, "", "", "", "", 9); !slices.Equal(l, []string{"k null*", "k " + v}) {
			t.Fatal(l)
		}
		if m := z.apagar(t, "k", ""); !m.Marca || m.Vid != vidNulo {
			t.Fatal(m)
		}
		espera(t, a.le("k", ""), "NoSuchKey")
		espera(t, a.le("k", v), "um")
		versionar(t, nos, versAtivo)
		v2 := z.por(t, "k", "dois")
		if l, _, _ := a.lista(t, "", "", "", "", 9); !slices.Equal(l, []string{"k " + v2 + "*", "k null-", "k " + v}) {
			t.Fatal(l)
		}
		integro(t, nos)
	})
}

func TestOrdemDasVersoes(t *testing.T) {
	v := proximaVersao(nil)
	for range 2000 {
		novo := proximaVersao(&Meta{V: v})
		aj, tr := versaoAjuste(v), versaoTroca(v)
		if !(v < aj && aj < versaoAjuste(aj) && versaoAjuste(aj) < tr && tr < versaoAjuste(tr) && tr < versaoTroca(tr) && versaoAjuste(tr) < versaoTroca(tr)) {
			t.Fatal("ordem errada", v, aj, tr)
		}
		if nanosDe(tr) != nanosDe(v) || nanosDe(aj) != nanosDe(v) {
			t.Fatal("o ajuste mudou a hora", aj, tr)
		}
		if versaoTroca(tr) >= novo || versaoAjuste(tr) >= novo {
			t.Fatal("o ajuste venceu uma gravação nova", v, novo)
		}
		switch rand.Intn(4) {
		case 0:
			v = aj
		case 1:
			v = tr
		case 2:
			v = novo
		}
	}
	s := time.Now().UnixNano()
	if seqDoVid(novoVid(s)) != s || novoVid(s+1) >= novoVid(s) {
		t.Fatal("versão mais nova deve vir antes")
	}
}

func TestAjustar(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		ctx := context.Background()
		a, z := nos[0], nos[len(nos)-1]
		tipo := func(k, vid, x string) {
			t.Helper()
			if _, err := a.c.ajustar(ctx, "bal", k, vid, func(m *Meta) error { m.Tipo = x; return nil }); err != nil {
				t.Fatal(err)
			}
		}
		ve := func(k, vid, x string) {
			t.Helper()
			m, err := z.lerObjeto(ctx, "bal", k, vid)
			if err != nil {
				t.Fatal(err)
			}
			espera(t, m.Tipo, x)
		}
		a.por(t, "k", "antigo")
		tipo("k", "", "t0")
		ve("k", "", "t0")
		versionar(t, nos, versAtivo)
		v1, v2 := a.por(t, "k", "um"), a.por(t, "k", "dois")
		ve("k", vidNulo, "t0")
		tipo("k", v1, "t1") // não é a vigente
		tipo("k", "", "t2")
		ve("k", v1, "t1")
		ve("k", v2, "t2")
		ve("k", "", "t2")
		a.apagar(t, "k", v2)
		ve("k", "", "t1") // volta com o ajuste
		tipo("k", v1, "t3")
		ve("k", "", "t3")
		ve("k", v1, "t3")
		espera(t, z.le("k", ""), "um")
		a.apagar(t, "k", v1) // a exclusão vence o ajuste feito depois da troca
		espera(t, z.le("k", v1), "NoSuchVersion")
		ve("k", "", "t0")
		espera(t, z.le("k", ""), "antigo")
		if _, err := a.c.ajustar(ctx, "bal", "k", v1, func(*Meta) error { return nil }); !errors.Is(err, errNaoExiste) {
			t.Fatal("ajustou versão apagada", err)
		}
		// Um ajuste calculado antes de uma gravação nova chega depois dela.
		velho, _ := a.c.registro(ctx, "bal", "k")
		v4 := a.por(t, "k", "quatro")
		atrasado := *velho
		atrasado.V, atrasado.VCop = versaoAjuste(velho.V), versaoAjuste(velho.VCop)
		if err := a.c.espalhar(ctx, &atrasado, a.c.donos("bal", "k")); err != nil {
			t.Fatal(err)
		}
		espera(t, z.le("k", ""), "quatro")
		ve("k", v4, "")
		repararTodos(t, nos)
		integro(t, nos)
	})
}

func TestServidorForaEReparo(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	a, b, c := nos[0], nos[1], nos[2]
	a.por(t, "velho", "velho")
	versionar(t, nos, versAtivo)
	v1, v2 := a.por(t, "k", "um"), a.por(t, "k", "dois")
	x1 := a.por(t, "x", "x um")
	c.fora.Store(true)
	v3 := a.por(t, "k", "tres")
	b.apagar(t, "k", v3)
	b.apagar(t, "k", v2)
	novo := b.por(t, "velho", "novo")
	mk := a.apagar(t, "x", "")
	espera(t, b.le("k", ""), "um")
	espera(t, b.le("velho", vidNulo), "velho")
	b.fora.Store(true)
	if err := a.c.gravar(context.Background(), &Meta{B: "bal", K: "k"}, strings.NewReader("y"), 1, nil); !errors.Is(err, errQuorum) {
		t.Fatal("gravou sem maioria", err)
	}
	if _, err := a.apagarObjeto(context.Background(), "bal", "k", v1, false); !errors.Is(err, errQuorum) {
		t.Fatal("apagou sem maioria", err)
	}
	b.fora.Store(false)
	c.fora.Store(false)
	for _, id := range arquivos(a.c.arm) { // o envio recusado; a limpeza diária faria isto
		if d, _ := a.c.arm.donoDoBlob(id); d == nil {
			a.c.arm.apagarBlob(id)
		}
	}
	repararTodos(t, []*noTeste{c, a, b}) // quem voltou é o primeiro a falar
	a.fora.Store(true)                   // agora depende de quem tinha ficado fora
	for _, n := range []*noTeste{b, c} {
		espera(t, n.le("k", ""), "um")
		espera(t, n.le("k", v1), "um")
		espera(t, n.le("k", v2), "NoSuchVersion")
		espera(t, n.le("k", v3), "NoSuchVersion")
		espera(t, n.le("velho", ""), "novo")
		espera(t, n.le("velho", novo), "novo")
		espera(t, n.le("velho", vidNulo), "velho")
		espera(t, n.le("x", ""), "NoSuchKey")
		espera(t, n.le("x", mk.Vid), "MethodNotAllowed")
		espera(t, n.le("x", x1), "x um")
	}
	a.fora.Store(false)
	integro(t, nos)
	for _, k := range []string{"k", "x", "velho"} {
		x, _ := a.c.arm.meta("bal", k)
		y, _ := c.c.arm.meta("bal", k)
		if x.V != y.V || x.Vid != y.Vid {
			t.Fatal("servidores discordam do vigente", k)
		}
	}
}

// Vários servidores gravam e apagam versões da mesma chave ao mesmo tempo.
func TestExclusoesSimultaneas(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		versionar(t, nos, versAtivo)
		fica := nos[0].por(t, "k", "fica")
		var vids []string
		for i := range 12 {
			vids = append(vids, nos[0].por(t, "k", fmt.Sprint(i)))
		}
		var wg sync.WaitGroup
		for i, v := range vids {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := nos[i%len(nos)].apagarObjeto(context.Background(), "bal", "k", v, false); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		repararTodos(t, nos)
		if l, _, _ := nos[0].lista(t, "", "", "", "", 99); !slices.Equal(l, []string{"k " + fica + "*"}) {
			t.Fatal(l)
		}
		for _, n := range nos {
			espera(t, n.le("k", ""), "fica")
		}
		integro(t, nos)
	})
}

// Uma gravação demorada, com versão já reservada, é passada por outra no meio.
func TestVersaoReservada(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		ctx := context.Background()
		versionar(t, nos, versAtivo)
		gravar := func(k string, meio func()) string {
			m := &Meta{B: "bal", K: k}
			if err := nos[0].c.reservar(ctx, m); err != nil {
				t.Fatal(err)
			}
			vid := m.Vid
			meio()
			if err := nos[0].c.gravar(ctx, m, strings.NewReader("lenta"), 5, nil); err != nil {
				t.Fatal(err)
			}
			espera(t, m.Vid, vid)
			return vid
		}
		vid := gravar("k", func() { nos[0].por(t, "k", "rapida") })
		espera(t, nos[0].le("k", ""), "rapida")
		espera(t, nos[0].le("k", vid), "lenta")
		vid = gravar("j", func() { nos[0].apagar(t, "j", nos[0].por(t, "j", "rapida")) })
		espera(t, nos[0].le("j", ""), "lenta")
		nos[0].apagar(t, "j", vid)
		espera(t, nos[0].le("j", ""), "NoSuchKey")
		repararTodos(t, nos)
		integro(t, nos)
	})
}

func TestListarVersoes(t *testing.T) {
	nos := subirTeste(t, 1, 1)
	s := nos[0]
	for _, k := range []string{"a", "a.txt", "p/1", "z"} {
		s.por(t, k, "antigo")
	}
	for i := range 5 {
		estado := versAtivo
		if i == 2 {
			estado = versSuspenso
		}
		versionar(t, nos, estado)
		s.por(t, "a", "x")
		s.por(t, "p/1", "x")
		s.por(t, "p/2", "x")
	}
	s.apagar(t, "a.txt", "")
	todas, _, _ := s.lista(t, "", "", "", "", 1000)
	if len(todas) != 5+2+5+5+1 {
		t.Fatal(len(todas), todas)
	}
	if n := strings.Count(strings.Join(todas, " "), "*"); n != 5 {
		t.Fatal("deveria haver uma vigente por chave", todas)
	}
	espera(t, todas[2], "a null") // a "null" foi a terceira gravação
	paginar := func(delim string, lim int, entre func(k, v string)) (r []string) {
		k, v := "", ""
		for range 100 {
			p, k2, v2 := s.lista(t, "", delim, k, v, lim)
			if len(p) == 0 {
				return
			}
			r, k, v = append(r, p...), k2, v2
			if entre != nil {
				entre(k, v)
			}
		}
		t.Fatal("a listagem não termina")
		return
	}
	pastas, _, _ := s.lista(t, "", "/", "", "", 1000)
	if len(pastas) != 5+2+1+1 || pastas[7] != "p/" {
		t.Fatal(pastas)
	}
	for lim := 1; lim < 8; lim++ {
		if r := paginar("", lim, nil); !slices.Equal(r, todas) {
			t.Fatal(lim, r)
		}
		if r := paginar("/", lim, nil); !slices.Equal(r, pastas) {
			t.Fatal(lim, r)
		}
	}
	if r, _, _ := s.lista(t, "p/1", "", "", "", 99); len(r) != 5 {
		t.Fatal(r)
	}
	// Esvaziar o balde: apaga cada item antes de pedir a página seguinte.
	paginar("", 1, func(k, v string) { s.apagar(t, k, v) })
	if r, _, _ := s.lista(t, "", "", "", "", 99); len(r) != 0 {
		t.Fatal("sobrou", r)
	}
	if n := len(arquivos(s.c.arm)); n != 0 {
		t.Fatal("sobraram arquivos", n)
	}
	if err := s.removerBalde(context.Background(), "bal"); err != nil {
		t.Fatal(err)
	}
}

// Mais versões do que cabe em uma página interna, com a "null" como vigente.
func TestMuitasVersoes(t *testing.T) {
	nos := subirTeste(t, 1, 1)
	a := nos[0].c.arm
	const n = 2500
	// Direto no índice: confirmar espera o disco a cada registro.
	err := a.db.Update(func(tx *bolt.Tx) error {
		for i := range n {
			m := &Meta{B: "bal", K: "k", V: fmt.Sprintf("%020d-aa", i+1)}
			m.numerar(versAtivo)
			if i == n-1 {
				m.Vid = vidNulo
			}
			if _, _, err := a.trocarRegistro(tx, m.comoVersao()); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	l, _, _ := nos[0].lista(t, "", "", "", "", 9999)
	if len(l) != n || l[0] != "k null*" {
		t.Fatal(len(l), l[0])
	}
	var r []string
	for k, v := "", ""; ; {
		p, k2, v2 := nos[0].lista(t, "", "", k, v, 1000)
		if len(p) == 0 {
			break
		}
		r, k, v = append(r, p...), k2, v2
	}
	if !slices.Equal(r, l) {
		t.Fatal("páginas diferem", len(r))
	}
}

func TestPoraoComVersoes(t *testing.T) {
	ctx := context.Background()
	hd := t.TempDir()
	s, err := montar(&Config{Dados: t.TempDir(), Porao: hd, Mestra: make([]byte, 32), Servidores: []string{"local"}, Eu: "local", Copias: 1, MaxPedidos: 9})
	if err != nil {
		t.Fatal(err)
	}
	defer s.c.arm.db.Close()
	n := &noTeste{Servidor: s}
	nos := []*noTeste{n}
	if err := s.criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	n.por(t, "k", "antigo")
	sempre := float64(poraoSempre)
	if err := s.mudarBalde(ctx, "bal", func(b *Balde) { b.Versoes, b.Porao = versAtivo, &sempre }, nil, 0); err != nil {
		t.Fatal(err)
	}
	v1, v2 := n.por(t, "k", "um"), n.por(t, "k", "dois")
	if q, _, err := s.descerParados(ctx); err != nil || q != 3 {
		t.Fatal("deveriam descer as três versões", q, err)
	}
	if f, _ := s.c.arm.frios(); f != 3 {
		t.Fatal(f)
	}
	espera(t, n.le("k", ""), "dois")
	espera(t, n.le("k", v1), "um")
	espera(t, n.le("k", vidNulo), "antigo")
	n.apagar(t, "k", v2) // a anterior volta do porão mesmo
	espera(t, n.le("k", ""), "um")
	if f, _ := s.c.arm.frios(); f != 2 || len(arquivos(s.c.arm)) != 2 {
		t.Fatal("apagar versão não liberou o porão", f)
	}
	integro(t, nos)
	if err := s.esvaziarPorao(ctx); err != nil {
		t.Fatal(err)
	}
	espera(t, n.le("k", ""), "um")
	espera(t, n.le("k", vidNulo), "antigo")
	integro(t, nos)
}

func TestCondicaoComMarcador(t *testing.T) {
	nos := subirTeste(t, 1, 1)
	versionar(t, nos, versAtivo)
	s := nos[0]
	cond := func(k, v string) func(*Meta) error {
		r := httptest.NewRequest("PUT", "/b/k", nil)
		r.Header.Set(k, v)
		f, err := s.condicaoEscrita(r)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	por := func(f func(*Meta) error) error {
		return s.c.gravar(context.Background(), &Meta{B: "bal", K: "k"}, strings.NewReader("x"), 1, f)
	}
	s.por(t, "k", "x")
	if err := por(cond("If-None-Match", "*")); !errors.Is(err, eCondicao) {
		t.Fatal(err)
	}
	s.apagar(t, "k", "")
	if err := por(cond("If-Match", "*")); !errors.Is(err, eSemObjeto) {
		t.Fatal("marcador conta como objeto", err)
	}
	if err := por(cond("If-None-Match", "*")); err != nil {
		t.Fatal("marcador impede gravar", err)
	}
}

// A resposta de uma gravação longa começa antes do fim, já com a versão.
func TestVersaoNoCabecalhoDemorado(t *testing.T) {
	t.Parallel()
	w, m := httptest.NewRecorder(), &Meta{Vid: novoVid(1)}
	err := demorado(w, m, func() (any, error) {
		time.Sleep(6 * time.Second)
		return xmlCopia{ETag: "x"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	espera(t, w.Result().Header.Get("X-Amz-Version-Id"), m.Vid)
}

// Ajustes feitos em outro servidor chegam depois da exclusão definitiva.
func TestAjusteAtrasadoNaoRessuscita(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	a := nos[0]
	a.por(t, "k", "um")
	v := a.por(t, "k", "") // vazio: não depende de o conteúdo ainda existir
	m, err := a.c.lerVersao(ctx, "bal", "k", v)
	if err != nil {
		t.Fatal(err)
	}
	a.apagar(t, "k", v)
	m.V = versaoAjuste(versaoAjuste(m.V))
	a.c.espalhar(ctx, m, a.c.donos("bal", "k"))
	a.c.espalhar(ctx, m.comoVersao(), a.c.donos("bal", "k"))
	espera(t, nos[1].le("k", v), "NoSuchVersion")
	espera(t, nos[1].le("k", ""), "um")
	integro(t, nos)
}
