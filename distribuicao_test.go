package main

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// grupo são servidores que podem ser religados com outra lista, sem perder a
// pasta nem o endereço.
type grupo struct {
	t      *testing.T
	nos    []*noTeste
	ends   map[string]string
	ligado []*atomic.Pointer[Cluster] // quem atende: um pedido atrasado pode chegar com o servidor já desligado
	urls   []string
	pastas []string
	copias int
	lista  []string // a que está em uso
}

func novoGrupo(t *testing.T, n int) *grupo {
	g := &grupo{t: t, ends: map[string]string{}}
	for i := range n {
		x, lig := &noTeste{}, &atomic.Pointer[Cluster]{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c := lig.Load()
			if x.fora.Load() || c == nil {
				http.Error(w, "fora do ar", 500)
				return
			}
			if f := x.filtro.Load(); f != nil && (*f)(w, r) {
				return
			}
			c.manipuladorInterno().ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		g.nos, g.ligado = append(g.nos, x), append(g.ligado, lig)
		// Nome fixo, e não a porta: os donos de cada registro são sempre os mesmos.
		nome := fmt.Sprintf("s%d.teste", i)
		g.ends[nome+":80"] = srv.Listener.Addr().String()
		g.urls, g.pastas = append(g.urls, "http://"+nome), append(g.pastas, t.TempDir())
	}
	t.Cleanup(func() { g.ligar(1) })
	return g
}

// ligar desliga todos e religa os dados, em uma lista só com eles.
func (g *grupo) ligar(copias int, quais ...int) []*noTeste {
	g.t.Helper()
	for _, x := range g.ligado {
		if c := x.Swap(nil); c != nil {
			c.arm.db.Close()
		}
	}
	var urls []string
	for _, i := range quais {
		urls = append(urls, g.urls[i])
	}
	if len(quais) == 1 {
		urls = []string{"local"}
	}
	g.copias, g.lista = copias, urls
	var r []*noTeste
	for j, i := range quais {
		g.montar(i, urls[j])
		r = append(r, g.nos[i])
	}
	return r
}

func (g *grupo) montar(i int, eu string) {
	g.t.Helper()
	s, err := montar(&Config{Dados: g.pastas[i], Mestra: make([]byte, 32), Servidores: g.lista, Eu: eu, Copias: g.copias, MaxPedidos: 100})
	if err != nil {
		g.t.Fatal(err)
	}
	g.usar(i, s)
}

// religar reinicia um servidor. Quem usa g.nos[i] ao mesmo tempo deve esperar.
func (g *grupo) religar(i int) {
	g.t.Helper()
	g.ligado[i].Swap(nil).arm.db.Close()
	g.montar(i, g.urls[i])
}

func (g *grupo) usar(i int, s *Servidor) {
	s.c.http.Transport.(*http.Transport).DialContext = func(ctx context.Context, rede, end string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, rede, g.ends[end])
	}
	g.nos[i].Servidor = s
	g.ligado[i].Store(s.c)
}

// assentar repara até todos saberem que os registros chegaram aos donos.
func assentar(t *testing.T, nos []*noTeste) {
	t.Helper()
	repararTodos(t, nos)
	for _, n := range nos {
		n.c.conferirDistribuicao(context.Background())
		if !n.c.distribuido.Load() {
			t.Fatal("a distribuição não termina")
		}
	}
}

func negar(rotas ...string) *func(http.ResponseWriter, *http.Request) bool {
	f := func(w http.ResponseWriter, r *http.Request) bool {
		for _, x := range rotas {
			if r.URL.Path == x {
				http.Error(w, "lento", 500)
				return true
			}
		}
		return false
	}
	return &f
}

// O original é o único que tem o balde, e recusa a promessa porque outra rodada
// passou na frente. Os dois vazios são maioria.
func TestRecusaMostraORegistro(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 3)
	um := g.ligar(1, 0)
	if err := errors.Join(um[0].criarBaldeNome(ctx, "bal"), um[0].marcar("antes")); err != nil {
		t.Fatal(err)
	}
	nos := g.ligar(3, 0, 1, 2)
	f := func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/i/prometer" {
			nos[0].c.arm.prometer(bBaldes, "bal", proximaVersao(nil))
		}
		return false
	}
	nos[0].filtro.Store(&f)
	if err := nos[1].criarBaldeNome(ctx, "bal"); !errors.Is(err, eBaldeExiste) {
		t.Error("criou por cima do que existe:", err)
	}
	if err := nos[2].marcar("depois"); err != nil {
		t.Error(err)
	}
	nos[0].filtro.Store(nil)
	repararTodos(t, nos)
	for _, n := range nos {
		if m := n.marcas(t); !m["antes"] || !m["depois"] {
			t.Fatal("configuração perdida", m)
		}
	}
}

// Logo depois de crescer, todos mudam, criam e removem os mesmos baldes ao mesmo
// tempo, com todos no ar: nada do que havia se perde.
func TestMudarBaldesLogoAposCrescer(t *testing.T) {
	ctx := context.Background()
	for rod := range 6 {
		g := novoGrupo(t, 3)
		um := g.ligar(1, 0)
		const N = 12
		nome := func(i int) string { return fmt.Sprint("balde", i) }
		for i := range N {
			if err := um[0].criarBaldeNome(ctx, nome(i)); err != nil {
				t.Fatal(err)
			}
			if err := um[0].mudarBalde(ctx, nome(i), func(b *Balde) { b.Cors = []RegraCors{{ID: "antes"}} }, nil, 0); err != nil {
				t.Fatal(err)
			}
			if err := um[0].c.gravar(ctx, &Meta{B: nome(i), K: "k"}, strings.NewReader("um"), 2, nil); err != nil {
				t.Fatal(err)
			}
		}
		nos := g.ligar(3, 0, 1, 2)
		atrasa := func(http.ResponseWriter, *http.Request) bool {
			time.Sleep(time.Duration(rand.Intn(3000)) * time.Microsecond)
			return false
		}
		for _, n := range nos {
			n.filtro.Store(&atrasa)
		}
		var mu sync.Mutex
		certas := map[string][]string{}
		var wg sync.WaitGroup
		for i := range N {
			for w := range 6 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					n := nos[w%3]
					switch {
					case w == 4:
						if err := n.criarBaldeNome(ctx, nome(i)); err == nil {
							t.Error("criou um balde que existe")
						}
					case w == 5:
						if err := n.removerBalde(ctx, nome(i)); err == nil {
							t.Error("removeu um balde cheio")
						}
					default:
						id := fmt.Sprint("m", w)
						if n.mudarBalde(ctx, nome(i), func(b *Balde) { b.Cors = append(b.Cors, RegraCors{ID: id}) }, nil, 0) == nil {
							mu.Lock()
							certas[nome(i)] = append(certas[nome(i)], id)
							mu.Unlock()
						}
					}
				}()
			}
		}
		wg.Wait()
		for _, n := range nos {
			n.filtro.Store(nil)
		}
		repararTodos(t, nos)
		for i := range N {
			b, err := nos[1].lerBalde(ctx, nome(i))
			if err != nil {
				t.Fatal(rod, nome(i), err)
			}
			tem := map[string]bool{}
			for _, c := range b.Cors {
				tem[c.ID] = true
			}
			for _, id := range append(certas[nome(i)], "antes") {
				if !tem[id] {
					t.Errorf("rodada %d: %s perdeu %q: %v", rod, nome(i), id, tem)
				}
			}
		}
	}
}

// O original não responde: o que só ele pode ter não é dado por inexistente.
func TestOriginalMudo(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 3)
	um := g.ligar(1, 0)
	if err := errors.Join(um[0].criarBaldeNome(ctx, "bal"), um[0].marcar("antes")); err != nil {
		t.Fatal(err)
	}
	nos := g.ligar(3, 0, 1, 2)
	nos[0].filtro.Store(negar("/i/prometer", "/i/aceitar")) // ainda dá para ler o que ele tem
	if err := nos[1].criarBaldeNome(ctx, "bal"); !errors.Is(err, eBaldeExiste) {
		t.Error(err)
	}
	nos[0].filtro.Store(negar("/i/prometer", "/i/meta"))
	if err := nos[1].criarBaldeNome(ctx, "bal"); !errors.Is(err, errQuorum) {
		t.Error(err)
	}
	nos[0].filtro.Store(negar("/i/listar")) // sem a lista dele, um balde cheio parece vazio
	if err := nos[1].removerBalde(ctx, "bal"); !errors.Is(err, errQuorum) {
		t.Error("removeu sem saber se o balde está vazio:", err)
	}
	nos[0].filtro.Store(nil)
	nos[0].fora.Store(true)
	if err := nos[1].criarBaldeNome(ctx, "bal"); !errors.Is(err, errQuorum) {
		t.Error(err)
	}
	nos[0].fora.Store(false)
	assentar(t, nos)
	nos[0].fora.Store(true) // já distribuído, um fora não atrapalha
	if err := nos[1].criarBaldeNome(ctx, "outro"); err != nil {
		t.Error(err)
	}
	if err := nos[2].marcar("depois"); err != nil {
		t.Error(err)
	}
	if m := nos[1].marcas(t); !m["antes"] || !m["depois"] {
		t.Error(m)
	}
}

// Enquanto a mudança de servidores não termina, a recusa diz o motivo.
func TestRecusaDizQueAMudancaNaoTerminou(t *testing.T) {
	ctx := context.Background()
	nos := novoGrupo(t, 3).ligar(3, 0, 1, 2)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	listar := func() error {
		return nos[1].c.listar(ctx, "bal", "", "", func(*Meta) (string, bool) { return "", false })
	}
	terminou := func(quer bool) {
		t.Helper()
		for _, e := range nos[1].c.estados(ctx) {
			if e.NoAr && e.Distribuido != quer {
				t.Fatalf("%s: distribuido = %v", e.Servidor, e.Distribuido)
			}
		}
	}
	nos[2].fora.Store(true)
	terminou(false)
	for _, err := range []error{listar(), nos[1].marcar("x"), nos[1].removerBalde(ctx, "bal")} {
		if !errors.Is(err, errQuorum) || paraErro(err) != eMudanca {
			t.Error("não disse o motivo:", err)
		}
	}
	nos[2].fora.Store(false)
	if err := errors.Join(listar(), nos[1].marcar("y")); err != nil {
		t.Error(err)
	}
	assentar(t, nos)
	terminou(true)
	nos[2].fora.Store(true)
	if err := listar(); err != nil {
		t.Error(err)
	}
	nos[0].fora.Store(true)
	if err := listar(); paraErro(err) != eIndisponivel {
		t.Error(err)
	}
}

// Com o cluster já grande, os donos trocam: só um dos novos conhece o registro,
// e a cópia dele é velha. Os antigos, que têm a nova, não respondem à promessa.
func TestDonosTrocamComCopiaVelha(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 5)
	nos := g.ligar(3, 0, 1, 2)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	assentar(t, nos)
	mudar := func(n *noTeste, nome, id string) error {
		return n.mudarBalde(ctx, nome, func(b *Balde) { b.Cors = append(b.Cors, RegraCors{ID: id}) }, nil, 0)
	}
	var nomes []string
	for i := range 60 {
		nomes = append(nomes, fmt.Sprint("balde", i))
		if err := errors.Join(nos[0].criarBaldeNome(ctx, nomes[i]), mudar(nos[0], nomes[i], "velha")); err != nil {
			t.Fatal(err)
		}
	}
	nos[2].fora.Store(true)
	for _, nome := range nomes {
		if err := mudar(nos[0], nome, "nova"); err != nil {
			t.Fatal(err)
		}
	}
	nos[2].fora.Store(false)
	nos = g.ligar(3, 0, 1, 2, 3, 4)
	nos[0].filtro.Store(negar("/i/prometer"))
	nos[1].filtro.Store(negar("/i/prometer"))
	testados := 0
	for _, nome := range nomes {
		antigos := 0
		for _, n := range nos[3].c.donos(bBaldes, nome) {
			if n.url == g.urls[0] || n.url == g.urls[1] {
				antigos++
			}
		}
		if antigos > 0 {
			continue
		}
		testados++
		if b, err := nos[3].lerBalde(ctx, nome); err != nil || len(b.Cors) != 2 {
			t.Fatal("leu a cópia velha", b, err)
		}
		if err := mudar(nos[3], nome, "depois"); err != nil {
			t.Fatal(err)
		}
		if b, err := nos[4].lerBalde(ctx, nome); err != nil || len(b.Cors) != 3 {
			t.Fatal("perdeu mudança confirmada", b, err)
		}
	}
	if testados == 0 {
		t.Skip("nenhum balde caiu nos donos certos")
	}
}

func TestFimDaDistribuicao(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 4)
	um := g.ligar(1, 0)
	if err := um[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	quantos := func(nos []*noTeste) (q int) {
		for _, n := range nos {
			if n.c.distribuido.Load() {
				q++
			}
		}
		return
	}
	conferir := func(o string, nos []*noTeste, quer int) {
		t.Helper()
		if q := quantos(nos); q != quer {
			t.Fatalf("%s: %d servidores dão a distribuição por terminada, esperava %d", o, q, quer)
		}
	}
	nos := g.ligar(3, 0, 1, 2)
	conferir("ao crescer", nos, 0)
	nos[2].fora.Store(true)
	for range 2 {
		nos[0].c.reparar(ctx)
		nos[1].c.reparar(ctx)
	}
	conferir("com um fora", nos, 0)
	nos[2].fora.Store(false)
	nos[1].c.reparar(ctx)
	nos[2].c.reparar(ctx)
	conferir("sem a volta do original", nos, 0)
	assentar(t, nos)
	conferir("todos deram a volta", nos, 3)
	nos = g.ligar(3, 0, 1, 2)
	conferir("depois de reiniciar", nos, 3)

	// Uma pasta esvaziada começa de novo, e só se dá por completa quando os
	// outros derem uma volta com ela no ar.
	g.pastas[2] = t.TempDir()
	nos = g.ligar(3, 0, 1, 2)
	nos[2].c.reparar(ctx)
	conferir("pasta nova", nos, 2)
	assentar(t, nos)
	conferir("pasta nova preenchida", nos, 3)

	nos = g.ligar(3, 0, 1, 2, 3)
	conferir("outra lista", nos, 0)
	nos = g.ligar(3, 0, 1, 2)
	conferir("de volta à lista antiga", nos, 0)
}

// Uma volta dada com um servidor fora não conta, mesmo que não falte entregar
// nada: ele ainda pode gravar, com a lista antiga, em quem já deu a volta.
func TestVoltaComUmForaNaoConta(t *testing.T) {
	ctx := context.Background()
	nos := novoGrupo(t, 3).ligar(3, 0, 1, 2)
	nos[2].fora.Store(true)
	if _, ok := nos[0].c.reparar(ctx); !ok {
		t.Fatal("não havia o que entregar")
	}
	nos[2].fora.Store(false)
	nos[1].c.reparar(ctx)
	nos[2].c.reparar(ctx)
	nos[1].c.conferirDistribuicao(ctx)
	if nos[1].c.distribuido.Load() || nos[2].c.distribuido.Load() {
		t.Fatal("contou a volta dada com um fora")
	}
	// Com todos de volta, quem deu aquela volta pede logo outra, e só uma.
	pediu := func(n *noTeste) bool {
		select {
		case <-n.c.reparo:
			return true
		default:
			return false
		}
	}
	pediu(nos[0])
	if nos[0].c.conferirDistribuicao(ctx); !pediu(nos[0]) {
		t.Fatal("ficou esperando a próxima volta")
	}
	if nos[1].c.conferirDistribuicao(ctx); pediu(nos[1]) {
		t.Fatal("pediu outra volta sem precisar")
	}
	assentar(t, nos)
}

// Um servidor ainda não foi reiniciado com a lista nova: ninguém muda baldes nem
// se desfaz do que ele ainda usa.
func TestListasDiferentes(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 4)
	nos := g.ligar(3, 0, 1, 2)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		nos[0].por(t, fmt.Sprint("k", i), "x")
	}
	repararTodos(t, nos)
	antes := nos[0].c
	nos = g.ligar(3, 0, 1, 2, 3)
	velha := *g.nos[0].cfg
	velha.Servidores = g.urls[:3]
	g.nos[0].c.arm.db.Close()
	s, err := montar(&velha)
	if err != nil {
		t.Fatal(err)
	}
	g.usar(0, s)
	if s.c.config() != antes.config() {
		t.Fatal("a lista deveria ser a antiga")
	}
	if err := nos[1].marcar("x"); !errors.Is(err, errQuorum) {
		t.Error(err)
	}
	nos[1].c.reparar(ctx)
	nos[2].c.reparar(ctx)
	for i := range 20 {
		if m, err := nos[1].c.arm.meta("bal", fmt.Sprint("k", i)); err != nil || m == nil {
			t.Fatal("descartou o que o servidor da lista antiga ainda conta", m, err)
		}
	}
}

// crescer deixa "k", de antes do versionamento, só no original, e o balde já
// conhecido pelos outros: o reparo leva os baldes primeiro.
func crescer(t *testing.T, antes func(um []*noTeste)) (*grupo, []*noTeste) {
	t.Helper()
	g := novoGrupo(t, 3)
	um := g.ligar(1, 0)
	if err := um[0].criarBaldeNome(context.Background(), "bal"); err != nil {
		t.Fatal(err)
	}
	um[0].por(t, "k", "antigo")
	if antes != nil {
		antes(um)
	}
	versionar(t, um, versAtivo)
	nos := g.ligar(3, 0, 1, 2)
	m, err := nos[0].c.arm.meta(bBaldes, "bal")
	for _, n := range nos[1:] {
		if err = errors.Join(err, n.c.arm.confirmar(m)); err != nil {
			t.Fatal(err)
		}
	}
	return g, nos
}

func (n *noTeste) versoesDe(t *testing.T, k string) string {
	t.Helper()
	l, _, _ := n.lista(t, k, "", "", "", 100)
	return fmt.Sprint(len(l))
}

// O objeto de antes do versionamento, que só o original tem, vira a versão
// "null" mesmo se quem o trocou não o viu.
func TestAntigoTrocadoSemSerVisto(t *testing.T) {
	ctx := context.Background()
	for _, op := range []string{"grava", "apaga", "grava e apaga a versão"} {
		// Quem leva a novidade ao outro primeiro: o original ou os novos.
		for _, ordem := range [][]int{{0, 1, 2}, {1, 2, 0}} {
			t.Run(fmt.Sprint(op, ordem), func(t *testing.T) {
				_, nos := crescer(t, nil)
				nos[0].fora.Store(true)
				vid := ""
				if op == "apaga" {
					vid = nos[1].apagar(t, "k", "").Vid
				} else {
					vid = nos[1].por(t, "k", "novo")
				}
				if _, err := nos[1].apagarObjeto(ctx, "bal", "k", vidNulo, false); paraErro(err) != eMudanca {
					t.Error("disse que não há a versão null:", err)
				}
				if op == "grava e apaga a versão" {
					if _, err := nos[1].apagarObjeto(ctx, "bal", "k", vid, false); paraErro(err) != eMudanca {
						t.Error("apagou sem saber qual é a anterior:", err)
					}
				}
				nos[0].fora.Store(false)
				espera(t, nos[1].le("k", vidNulo), "antigo") // antes de qualquer reparo
				espera(t, nos[1].versoesDe(t, "k"), "2")
				if op == "grava e apaga a versão" {
					nos[1].apagar(t, "k", vid)
					espera(t, nos[2].le("k", ""), "antigo")
				}
				for _, i := range ordem {
					nos[i].c.reparar(ctx)
				}
				assentar(t, nos)
				for _, n := range nos {
					espera(t, n.le("k", vidNulo), "antigo")
				}
				if op == "grava e apaga a versão" {
					espera(t, nos[1].le("k", ""), "antigo")
				}
				integro(t, nos)
			})
		}
	}
}

// Do que se estragou não há o que pôr a salvo: dá para gravar por cima, e o
// registro continua com quem o tem até alguém apagá-lo.
func TestGravarPorCimaDoQueSeEstragou(t *testing.T) {
	_, nos := crescer(t, func(um []*noTeste) {
		for _, id := range arquivos(um[0].c.arm) {
			p, err := um[0].c.arm.caminho(id)
			if err = errors.Join(err, os.Remove(p)); err != nil {
				t.Fatal(err)
			}
		}
	})
	nos[1].por(t, "k", "novo")
	assentar(t, nos)
	espera(t, nos[2].le("k", ""), "novo")
	if m, _ := nos[0].c.arm.meta(bVersoes, chaveVersao("bal", "k", vidNulo)); !m.vivo() || nos[0].c.perdidos.Load() != 1 {
		t.Error("o registro foi esquecido", m)
	}
	nos[0].apagar(t, "k", vidNulo)
	assentar(t, nos)
	if q := nos[0].c.perdidos.Load(); q != 0 {
		t.Error(q)
	}
}

// O mesmo de TestAntigoTrocadoSemSerVisto, quando o original deixa de ser dono: o que foi gravado depois nunca
// chega a ele, e só o reparo dele, ou uma leitura de todos, conta o que ele tem.
func TestAntigoForaDosDonos(t *testing.T) {
	ctx := context.Background()
	for _, apaga := range []bool{false, true} {
		g := novoGrupo(t, 3)
		um := g.ligar(1, 0)
		if err := um[0].criarBaldeNome(ctx, "bal"); err != nil {
			t.Fatal(err)
		}
		for i := range 20 {
			um[0].por(t, fmt.Sprint("k", i), "antigo")
		}
		versionar(t, um, versAtivo)
		nos := g.ligar(2, 0, 1, 2)
		k := ""
		for i := range 20 {
			if x := fmt.Sprint("k", i); !slices.Contains(nos[0].c.donos("bal", x), nos[0].c.eu) {
				k = x
			}
		}
		m, err := nos[0].c.arm.meta(bBaldes, "bal")
		for _, n := range nos[1:] {
			if err = errors.Join(err, n.c.arm.confirmar(m)); err != nil {
				t.Fatal(err)
			}
		}
		nos[0].fora.Store(true)
		vid := nos[1].por(t, k, "novo")
		nos[0].fora.Store(false)
		if apaga {
			nos[1].apagar(t, k, vid)
			espera(t, nos[2].le(k, ""), "antigo")
		}
		nos[0].c.reparar(ctx)
		assentar(t, nos)
		if m, _ := nos[0].c.arm.meta("bal", k); m != nil {
			t.Error("quem não é dono ainda o guarda")
		}
		for _, n := range nos {
			espera(t, n.le(k, vidNulo), "antigo")
		}
		integro(t, nos)
	}
}

// A exclusão do vigente chega a um servidor que ainda tem o antigo: nos dois
// sentidos, ele fica como "null" e volta a ser o vigente.
func TestVigenteApagadoNaoLevaOAntigo(t *testing.T) {
	for _, chegaDepois := range []bool{false, true} {
		nos := subirTeste(t, 3, 3)
		a := nos[0].c.arm
		nos[0].por(t, "k", "antigo")
		velho, _ := a.meta("bal", "k")
		versionar(t, nos, versAtivo)
		x := novoVigente("bal", "k", nil, versaoTroca(proximaVersao(velho)))
		if chegaDepois {
			if err := errors.Join(a.descartar("bal", "k", velho.V), a.db.Update(func(tx *bolt.Tx) error { _, _, err := a.trocarRegistro(tx, x); return err })); err != nil {
				t.Fatal(err)
			}
			if err := nos[1].c.entregar(context.Background(), nos[1].c.nos[0], velho); err != nil {
				t.Fatal(err)
			}
		} else if err := a.confirmar(x); err != nil {
			t.Fatal(err)
		}
		if n, _ := a.meta(bVersoes, chaveVersao("bal", "k", vidNulo)); !n.vivo() || n.Blob != velho.Blob {
			t.Fatal("perdeu o antigo", chegaDepois, n)
		}
		repararTodos(t, nos)
		espera(t, nos[2].le("k", ""), "antigo")
		integro(t, nos)
	}
}

// Um servidor perdeu uma exclusão de antes do versionamento: a cópia velha dele
// não volta como versão "null" quando a chave é usada de novo.
func TestApagadoAntesNaoViraNull(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	nos[0].por(t, "k", "apagado")
	nos[2].fora.Store(true)
	nos[0].apagar(t, "k", "")
	nos[2].fora.Store(false)
	versionar(t, nos, versAtivo)
	nos[0].por(t, "k", "novo")
	repararTodos(t, nos)
	for _, n := range nos {
		espera(t, n.le("k", vidNulo), "NoSuchVersion")
		espera(t, n.versoesDe(t, "k"), "1")
	}
	integro(t, nos)
}

// Um só respondeu que não tem, e o outro não respondeu: não dá para dizer que
// não existe. Gravar não depende disso.
func TestInexistenteSoComTodos(t *testing.T) {
	ctx := context.Background()
	_, nos := crescer(t, func(um []*noTeste) { um[0].por(t, "outro", "x") })
	n := nos[1]
	nos[0].fora.Store(true)
	espera(t, n.le("k", ""), "ServiceUnavailable")
	espera(t, n.le("k", vidNulo), "ServiceUnavailable")
	if _, err := n.apagarObjeto(ctx, "bal", "k", vidNulo, false); paraErro(err) != eMudanca {
		t.Error(err)
	}
	existe := errors.New("existe")
	se := func(m *Meta) error {
		if m != nil {
			return existe
		}
		return nil
	}
	if err := n.c.gravar(ctx, &Meta{B: "bal", K: "k"}, strings.NewReader("y"), 1, se); paraErro(err) != eMudanca {
		t.Error("gravou por cima sem poder conferir a condição:", err)
	}
	r := &Meta{B: "bal", K: "outro"}
	if err := n.c.reservar(ctx, r); err != nil || r.Vid == "" {
		t.Error("cópia e envio em partes também gravam:", err)
	}
	n.por(t, "outro", "novo")
	n.por(t, "chave nova", "um")
	espera(t, nos[2].le("chave nova", ""), "um")
	n.apagar(t, "chave nova", "")
	espera(t, nos[2].le("chave nova", ""), "NoSuchKey") // o marcador foi visto: é certo
	if err := n.c.gravar(ctx, &Meta{B: "bal", K: "chave nova"}, strings.NewReader("y"), 1, se); err != nil {
		t.Error(err)
	}
	nos[0].fora.Store(false)
	if err := n.c.gravar(ctx, &Meta{B: "bal", K: "k"}, strings.NewReader("y"), 1, se); !errors.Is(err, existe) {
		t.Error(err)
	}
	espera(t, n.le("nada", ""), "NoSuchKey")
	espera(t, n.le("nada", vidNulo), "NoSuchVersion")
	assentar(t, nos)
	nos[0].fora.Store(true)
	espera(t, n.le("nada", ""), "NoSuchKey")
	espera(t, n.le("k", ""), "antigo")
	espera(t, n.le("outro", vidNulo), "x")
}

// O original tem a "null" ora como vigente, ora como versão. Ele troca em uma das
// leituras e falha em outra: nem assim ela é dada por inexistente.
func TestNullConvertidaNoMeioDaLeitura(t *testing.T) {
	for troca := range int32(4) {
		for falha := range int32(5) {
			_, nos := crescer(t, nil)
			nos[0].fora.Store(true)
			nos[1].por(t, "k", "novo")
			nos[0].fora.Store(false)
			novo, _ := nos[1].c.arm.meta("bal", "k")
			var vez atomic.Int32
			f := func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/i/meta" {
					return false
				}
				v := vez.Add(1)
				if v == troca+1 {
					if err := nos[1].c.entregar(context.Background(), nos[1].c.nos[0], novo); err != nil {
						t.Error(err)
					}
				}
				if v == falha {
					http.Error(w, "lento", 500)
				}
				return v == falha
			}
			nos[0].filtro.Store(&f)
			for range 2 {
				if s := nos[1].le("k", vidNulo); s != "antigo" && s != "ServiceUnavailable" {
					t.Error(troca, falha, s)
				}
			}
		}
	}
}

// Quem tem o registro responde, e quem tem o conteúdo, não.
func TestConteudoSoEmQuemNaoResponde(t *testing.T) {
	_, nos := crescer(t, nil)
	nos[0].filtro.Store(negar("/i/blob/" + arquivos(nos[0].c.arm)[0]))
	espera(t, nos[1].le("k", ""), "ServiceUnavailable")
	nos[0].filtro.Store(nil)
	espera(t, nos[1].le("k", ""), "antigo")
}

// Sem versionamento, apagar o que não dá para ver deixa a marca, que vence
// quando o servidor volta.
func TestApagarSemVer(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 3)
	um := g.ligar(1, 0)
	if err := um[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	um[0].por(t, "k", "x")
	nos := g.ligar(3, 0, 1, 2)
	m, _ := nos[0].c.arm.meta(bBaldes, "bal")
	for _, n := range nos[1:] {
		if err := n.c.arm.confirmar(m); err != nil {
			t.Fatal(err)
		}
	}
	nos[0].fora.Store(true)
	nos[1].apagar(t, "k", "")
	nos[0].fora.Store(false)
	espera(t, nos[2].le("k", ""), "NoSuchKey")
	assentar(t, nos)
	for _, n := range nos {
		espera(t, n.le("k", ""), "NoSuchKey")
	}
}

// Uma exclusão que falhou deixou a marca em um servidor só. Repetida, ela só dá
// certo com a marca na maioria: aquele servidor pode nunca mais voltar.
func TestRepetirExclusaoQueFalhou(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	nos[0].por(t, "solto", "x")
	m, _ := nos[0].c.arm.meta("bal", "solto")
	marca := &Meta{B: "bal", K: "solto", V: proximaVersao(m), Del: true, Mod: time.Now().UnixMilli()}
	versionar(t, nos, versAtivo)
	vid := nos[0].por(t, "k", "um")
	nos[0].por(t, "k", "dois")
	v, _ := nos[0].c.arm.meta(bVersoes, chaveVersao("bal", "k", vid))
	morta := &Meta{B: bVersoes, K: v.K, V: versaoTroca(v.V), Vid: vid, Seq: v.seq(), Del: true, Mod: time.Now().UnixMilli()}
	for _, x := range []*Meta{marca, morta} {
		if err := nos[2].c.arm.confirmar(x); err != nil {
			t.Fatal(err)
		}
	}
	// O servidor da marca atende: ele sempre a vê.
	if err := nos[2].c.apagar(context.Background(), "bal", "solto"); err != nil {
		t.Fatal(err)
	}
	nos[2].apagar(t, "k", vid)
	nos[2].fora.Store(true)
	espera(t, nos[0].le("solto", ""), "NoSuchKey")
	espera(t, nos[0].le("k", vid), "NoSuchVersion")
}

// envelhecer faz as exclusões deste servidor parecerem de dias atrás.
func (n *noTeste) envelhecer(t *testing.T, dias int) {
	t.Helper()
	n.envelhecerSe(t, dias, func(m *Meta) bool { return m.Del })
}

func (n *noTeste) envelhecerSe(t *testing.T, dias int, qual func(*Meta) bool) {
	t.Helper()
	var ms []*Meta
	err := n.c.arm.percorrer(500, func(x []*Meta) error { ms = append(ms, x...); return nil })
	err = errors.Join(err, n.c.arm.db.Update(func(tx *bolt.Tx) error {
		for _, m := range ms {
			if qual(m) {
				m.Mod -= int64(dias) * 24 * time.Hour.Milliseconds()
				v, err := json.Marshal(m)
				if err = errors.Join(err, tx.Bucket(bktMeta).Put(chaveIdx(m.B, m.K), v)); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
}

func (n *noTeste) exclusoes(t *testing.T) (q int) {
	t.Helper()
	if err := n.c.arm.percorrer(500, func(ms []*Meta) error {
		for _, m := range ms {
			if m.Del {
				q++
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return
}

// Um servidor morre ao crescer de 3 para 5, e os donos antigos guardam a cópia
// do que foi apagado: a marca da exclusão espera por elas, mesmo vencida.
func TestExclusaoEsperaADistribuicao(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 5)
	nos := g.ligar(3, 0, 1, 2)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	const N = 40
	for i := range N {
		nos[0].por(t, fmt.Sprint("k", i), "x")
	}
	assentar(t, nos)
	nos = g.ligar(3, 0, 1, 2, 3, 4)
	nos[4].fora.Store(true)
	voltas := func() {
		for range 3 {
			for _, n := range nos[:4] {
				n.c.reparar(ctx)
			}
		}
	}
	voltas()
	for i := range N {
		nos[0].apagar(t, fmt.Sprint("k", i), "")
	}
	voltas()
	for _, n := range nos[:4] {
		n.envelhecer(t, 11)
	}
	voltas()
	// O morto não pode voltar com os dados antigos: entra vazio no lugar.
	g.pastas[4] = t.TempDir()
	g.religar(4)
	nos[4].fora.Store(false)
	assentar(t, nos)
	for i := range N {
		espera(t, nos[1].le(fmt.Sprint("k", i), ""), "NoSuchKey")
	}
	for range 2 {
		for _, n := range nos {
			n.envelhecer(t, 11)
		}
		repararTodos(t, nos)
	}
	for i, n := range nos {
		if q := n.exclusoes(t); q != 0 {
			t.Errorf("servidor %d ainda guarda %d exclusões vencidas", i, q)
		}
	}
}

// O que já não tem conserto não impede a mudança de terminar, mas aparece. Uma
// falha passageira continua impedindo.
func TestSemCopiaBoaNaoSeguraAMudanca(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 3)
	um := g.ligar(1, 0)
	if err := um[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"bom", "ruim", "sumiu", "passageiro"} {
		um[0].por(t, k, "texto de "+k)
	}
	arq := func(k string) string {
		m, err := um[0].c.registro(ctx, "bal", k)
		if err != nil {
			t.Fatal(err)
		}
		p, err := um[0].c.arm.caminho(m.Blob)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	ruim, passageiro := arq("ruim"), arq("passageiro")
	bom, err := os.ReadFile(ruim)
	b := append([]byte{}, bom...)
	b[3] ^= 1
	if err = errors.Join(err, os.WriteFile(ruim, b, 0o600), os.Remove(arq("sumiu"))); err != nil {
		t.Fatal(err)
	}
	nos := g.ligar(3, 0, 1, 2)
	id := "/i/blob/" + passageiro[strings.LastIndexByte(passageiro, '/')+1:]
	nos[1].filtro.Store(negar(id))
	voltas := func() {
		for range 3 {
			for _, n := range nos {
				n.c.reparar(ctx)
				n.c.conferirDistribuicao(ctx)
			}
		}
	}
	voltas()
	if nos[0].c.distribuido.Load() {
		t.Fatal("terminou com uma cópia por entregar")
	}
	nos[1].filtro.Store(nil)
	voltas()
	for i, n := range nos {
		if !n.c.distribuido.Load() {
			t.Fatal("não termina por causa do que não tem conserto", i)
		}
	}
	if q := nos[0].c.estadoLocal().Perdidos; q != 2 {
		t.Error("sem cópia boa:", q)
	}
	espera(t, nos[1].le("passageiro", ""), "texto de passageiro")
	var l []string
	if err := nos[1].c.listar(ctx, "bal", "", "", func(m *Meta) (string, bool) { l = append(l, m.K); return "", false }); err != nil || fmt.Sprint(l) != "[bom passageiro ruim sumiu]" {
		t.Error("foi esquecido:", l, err)
	}
	// Alguém repõe o arquivo de um backup: o reparo termina o serviço.
	if err := os.WriteFile(ruim, bom, 0o600); err != nil {
		t.Fatal(err)
	}
	voltas()
	if q := nos[0].c.estadoLocal().Perdidos; q != 1 {
		t.Error("sem cópia boa:", q)
	}
	espera(t, nos[1].le("ruim", ""), "texto de ruim")
	nos[1].apagar(t, "sumiu", "")
	voltas()
	if q := nos[0].c.estadoLocal().Perdidos; q != 0 {
		t.Error("o que foi apagado ainda conta:", q)
	}
	for _, n := range nos {
		if m, err := n.c.arm.meta("bal", "sumiu"); err != nil || m.vivo() {
			t.Error("não foi apagado:", m, err)
		}
	}
}

func (n *noTeste) iniciar(t *testing.T, k string) string {
	t.Helper()
	w := httptest.NewRecorder()
	if err := n.iniciarEnvio(w, httptest.NewRequest("POST", "/bal/"+k+"?uploads", nil), "bal", k); err != nil {
		t.Fatal(err)
	}
	var x struct{ UploadId string }
	if err := xml.Unmarshal(w.Body.Bytes(), &x); err != nil {
		t.Fatal(err)
	}
	return x.UploadId
}

func (n *noTeste) parte(t *testing.T, k, id string, num int, corpo string) string {
	t.Helper()
	w, r := httptest.NewRecorder(), httptest.NewRequest("PUT", fmt.Sprintf("/bal/%s?uploadId=%s&partNumber=%d", k, id, num), strings.NewReader(corpo))
	if err := n.enviarParte(w, r, "bal", k, &Quem{}, &ctxAssin{}); err != nil {
		t.Fatal(err)
	}
	return w.Header().Get("ETag")
}

// concluir recebe os ETags das partes 1, 2... O vazio pula a parte.
func (n *noTeste) concluir(k, id string, etags ...string) error {
	corpo := "<CompleteMultipartUpload>"
	for i, e := range etags {
		if e != "" {
			corpo += fmt.Sprintf("<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>", i+1, e)
		}
	}
	r := httptest.NewRequest("POST", "/bal/"+k+"?uploadId="+id, strings.NewReader(corpo+"</CompleteMultipartUpload>"))
	return n.concluirEnvio(httptest.NewRecorder(), r, "bal", k, &ctxAssin{})
}

// Antes de a mudança terminar, um servidor fora não impede de enviar em partes,
// e só vale a parte que o cliente citou.
func TestPartesComUmForaNaMudanca(t *testing.T) {
	ctx := context.Background()
	for fora := range 3 {
		nos := novoGrupo(t, 3).ligar(3, 0, 1, 2)
		if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
			t.Fatal(err)
		}
		a, b := nos[(fora+1)%3], nos[(fora+2)%3]
		id := nos[fora].iniciar(t, "k")
		grande := strings.Repeat("a", minParte)
		velha := nos[fora].parte(t, "k", id, 1, strings.Repeat("v", minParte))
		sobra := nos[fora].iniciar(t, "sobra")
		nos[fora].parte(t, "sobra", sobra, 1, "x")

		if err := nos[fora].c.arm.confirmar(&Meta{B: bPartes, K: chaveParte(id, 9), V: proximaVersao(nil), Mod: time.Now().UnixMilli()}); err != nil {
			t.Fatal(err)
		}

		nos[fora].fora.Store(true)
		um, dois := a.parte(t, "k", id, 1, grande), b.parte(t, "k", id, 2, "fim")
		a.parte(t, "k", id, 3, "não citada")
		if err := b.concluir("k", id, velha, dois); err != eParte {
			t.Error("aceitou a parte trocada por outra:", err)
		}
		if err := b.concluir("k", id, um, "", "", "", "", "", "", "", um); !errors.Is(err, errMudanca) {
			t.Error("não disse que a parte pode estar em quem não responde:", err)
		}
		if err := b.concluir("k", id, um, dois); err != nil {
			t.Fatalf("com o servidor %d fora: %v", fora, err)
		}
		if err := a.concluir("k", id, um, dois); err != nil {
			t.Error("repetir o que já deu certo:", err)
		}
		w := httptest.NewRecorder()
		if err := a.cancelarEnvio(w, httptest.NewRequest("DELETE", "/bal/sobra?uploadId="+sobra, nil), "bal", "sobra"); err != nil {
			t.Error("cancelar:", err)
		}

		nos[fora].fora.Store(false)
		assentar(t, nos)
		sobras := func() (r []string) {
			if err := a.c.listar(ctx, bPartes, "", "", func(m *Meta) (string, bool) { r = append(r, m.K); return "", false }); err != nil {
				t.Fatal(err)
			}
			return
		}
		if s := sobras(); !slices.Equal(s, []string{chaveParte(id, 9)}) {
			t.Error("só a parte que ninguém mais tinha devia sobrar:", s)
		}
		if err := b.concluir("k", id, um, dois); err != nil {
			t.Error("repetir depois da mudança:", err)
		}
		// Passados 8 dias, a limpeza leva o que sobrou.
		for _, n := range nos {
			n.envelhecerSe(t, 9, func(m *Meta) bool { return m.B == bPartes })
		}
		for _, n := range nos {
			n.c.limparEnvios(ctx)
		}
		if s := sobras(); len(s) > 0 {
			t.Error("a limpeza deixou partes:", s)
		}
		for _, n := range nos {
			espera(t, n.le("k", ""), grande+"fim")
		}
		integro(t, nos)
	}
}

// Este servidor lembra do balde sem versionamento, e o único que tem o objeto
// não responde: a gravação e a exclusão valem pelo que o balde é agora.
func TestBaldeLembradoDuranteAMudanca(t *testing.T) {
	for _, apaga := range []bool{false, true} {
		_, nos := crescer(t, nil)
		nos[1].baldes.por("bal", &Balde{})
		nos[0].fora.Store(true)
		if apaga {
			nos[1].apagar(t, "k", "")
		} else {
			nos[1].por(t, "k", "novo")
		}
		nos[0].fora.Store(false)
		assentar(t, nos)
		for _, n := range nos {
			espera(t, n.le("k", vidNulo), "antigo")
			espera(t, n.versoesDe(t, "k"), "2") // com a gravação ou o marcador
		}
		integro(t, nos)
	}
}
