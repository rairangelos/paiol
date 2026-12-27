package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// grupo são servidores que podem ser religados com outra lista, sem perder a
// pasta nem o endereço.
type grupo struct {
	t      *testing.T
	nos    []*noTeste
	ligado []*atomic.Pointer[Cluster] // quem atende: um pedido atrasado pode chegar com o servidor já desligado
	urls   []string
	pastas []string
}

func novoGrupo(t *testing.T, n int) *grupo {
	g := &grupo{t: t}
	for range n {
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
		g.urls, g.pastas = append(g.urls, srv.URL), append(g.pastas, t.TempDir())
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
	var r []*noTeste
	for j, i := range quais {
		s, err := montar(&Config{Dados: g.pastas[i], Mestra: make([]byte, 32), Servidores: urls, Eu: urls[j], Copias: copias, MaxPedidos: 100})
		if err != nil {
			g.t.Fatal(err)
		}
		g.usar(i, s)
		r = append(r, g.nos[i])
	}
	return r
}

func (g *grupo) usar(i int, s *Servidor) {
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
