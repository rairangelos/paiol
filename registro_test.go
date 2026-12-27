package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Testes de Cluster.mudarRegistro: nenhuma mudança confirmada se perde.

func (n *noTeste) marcar(id string) error {
	return n.mudarBalde(context.Background(), "bal", func(b *Balde) { b.Cors = append(b.Cors, RegraCors{ID: id}) }, nil, 0)
}

func (n *noTeste) marcas(t *testing.T) map[string]bool {
	t.Helper()
	b, err := n.lerBalde(context.Background(), "bal")
	if err != nil {
		t.Fatal(err)
	}
	r := map[string]bool{}
	for _, c := range b.Cors {
		r[c.ID] = true
	}
	return r
}

// Pedidos somem, respostas somem depois de o servidor ter gravado, e o reparo
// roda no meio.
func TestMudancasComFalhas(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	for _, n := range nos {
		f := func(w http.ResponseWriter, r *http.Request) bool {
			switch rand.Intn(8) {
			case 0: // o pedido não chega
			case 1: // chega, mas a resposta se perde
				n.c.manipuladorInterno().ServeHTTP(httptest.NewRecorder(), r)
			default:
				return false
			}
			http.Error(w, "caiu", 502)
			return true
		}
		n.filtro.Store(&f)
	}
	var mu sync.Mutex
	var certas []string
	var wg sync.WaitGroup
	for w := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 12 {
				id := fmt.Sprint(w, "-", i)
				if nos[w%3].marcar(id) == nil {
					mu.Lock()
					certas = append(certas, id)
					mu.Unlock()
				}
				if i%4 == 3 {
					nos[w%3].c.reparar(context.Background())
				}
			}
		}()
	}
	wg.Wait()
	for _, n := range nos {
		n.filtro.Store(nil)
	}
	if len(certas) < 20 {
		t.Fatal("quase nada foi aceito", len(certas))
	}
	conferir := func() {
		t.Helper()
		for i, n := range nos {
			tem := n.marcas(t)
			for _, id := range certas {
				if !tem[id] {
					t.Fatalf("servidor %d: a mudança %s foi confirmada e se perdeu", i, id)
				}
			}
		}
	}
	conferir()
	repararTodos(t, nos)
	conferir()
}

func TestMudancaSemMaioria(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	nos[2].fora.Store(true)
	if err := nos[0].marcar("um fora"); err != nil {
		t.Fatal(err)
	}
	nos[1].fora.Store(true)
	if err := nos[0].marcar("dois fora"); !errors.Is(err, errQuorum) {
		t.Fatal(err)
	}
	nos[1].fora.Store(false)
	nos[2].fora.Store(false)
	if err := nos[2].marcar("depois"); err != nil { // quem perdeu a primeira não a desfaz
		t.Fatal(err)
	}
	if m := nos[1].marcas(t); !m["um fora"] || !m["depois"] {
		t.Fatal(m)
	}
}

// Servidor desatualizado não conhece as rotas novas.
func TestMudancaComServidorAntigo(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	antigo := func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/i/prometer" || r.URL.Path == "/i/aceitar" {
			http.Error(w, "não existe", 404)
			return true
		}
		return false
	}
	nos[2].filtro.Store(&antigo)
	if err := nos[0].marcar("a"); err != nil {
		t.Fatal("dois atualizados são maioria", err)
	}
	nos[1].filtro.Store(&antigo)
	if err := nos[0].marcar("b"); err == nil || !strings.Contains(err.Error(), "Atualize") {
		t.Fatal(err)
	}
	if m := nos[0].marcas(t); !m["a"] || m["b"] {
		t.Fatal(m)
	}
	nos[1].filtro.Store(nil)
	repararTodos(t, nos)
	if m := nos[2].marcas(t); !m["a"] { // o reparo leva a mudança ao antigo
		t.Fatal(m)
	}
}

// Criar um balde e perder a resposta da primeira tentativa não é "já existe".
func TestCriarBaldeRespostaPerdida(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	for _, n := range nos[1:] {
		var uma sync.Once
		f := func(w http.ResponseWriter, r *http.Request) (caiu bool) {
			if r.URL.Path == "/i/aceitar" {
				uma.Do(func() {
					caiu = true
					n.c.arm.prometer(bBaldes, "outro", proximaVersao(nil)) // outro servidor passou na frente
					n.c.manipuladorInterno().ServeHTTP(w, r)
				})
			}
			return
		}
		n.filtro.Store(&f)
	}
	if err := nos[0].criarBaldeNome(context.Background(), "outro"); err != nil {
		t.Fatal(err)
	}
	if err := nos[1].criarBaldeNome(context.Background(), "outro"); !errors.Is(err, eBaldeExiste) {
		t.Fatal(err)
	}
}

func TestPromessaSobreviveAReinicio(t *testing.T) {
	dir := t.TempDir()
	v1, v2 := proximaVersao(nil), proximaVersao(&Meta{V: proximaVersao(nil)})
	a, err := abrirArmazem(dir, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := a.prometer("_x", "k", v2); err != nil || !r.OK {
		t.Fatal(r, err)
	}
	a.db.Close()
	if a, err = abrirArmazem(dir, 0, false); err != nil {
		t.Fatal(err)
	}
	defer a.db.Close()
	velha := &Meta{B: "_x", K: "k", V: v1}
	if r, err := a.aceitar(velha); err != nil || r.OK || r.V != v2 {
		t.Fatal("aceitou rodada vencida", r, err)
	}
	// O reparo traz a velha: ela existe aqui, mas não conta para quem a propôs.
	if err := a.confirmar(velha); err != nil {
		t.Fatal(err)
	}
	if r, err := a.aceitar(velha); err != nil || r.OK {
		t.Fatal("aceitou rodada vencida que o reparo trouxe", r, err)
	}
	if r, err := a.aceitar(&Meta{B: "_x", K: "k", V: v2}); err != nil || !r.OK {
		t.Fatal(r, err)
	}
	if r, err := a.prometer("_x", "k", v1); err != nil || r.OK {
		t.Fatal("prometeu rodada velha", r, err)
	}
}

// Enquanto confirmar segura a trava de leitura, ninguém tira o arquivo do lugar.
func TestTravaDoConteudo(t *testing.T) {
	a := subirTeste(t, 3, 3)[0].c.arm
	if err := a.prepararPorao(t.TempDir(), 0); err != nil {
		t.Fatal(err)
	}
	velho := time.Now().Add(-72 * time.Hour)
	for nome, mexer := range map[string]func(id string){
		"apagar": a.apagarBlob,
		"descer": func(id string) { a.mover(id, true) },
		"orfaos": func(string) { a.limparOrfaosEm(a.dir) },
	} {
		id := hexAleatorio(16)
		sha, _, err := a.gravarBlob(id, bytes.NewReader(make([]byte, tamCifrado(5))), "")
		if err != nil {
			t.Fatal(err)
		}
		m := &Meta{B: "bal", K: nome, V: proximaVersao(nil), Blob: id, Tam: 5, Sha: sha}
		if nome == "descer" {
			if err := a.confirmar(m); err != nil {
				t.Fatal(err)
			}
		}
		p, _ := a.caminho(id)
		os.Chtimes(p, velho, velho)
		trava := a.travaBlob(id)
		trava.RLock()
		fim := make(chan bool)
		go func() { mexer(id); close(fim) }()
		select {
		case <-fim:
			t.Errorf("%s: não esperou a trava", nome)
		case <-time.After(300 * time.Millisecond):
		}
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s: o arquivo saiu do lugar", nome)
		}
		if nome != "descer" { // o registro passa a usar o conteúdo antes de a trava soltar
			if err := a.db.Update(func(tx *bolt.Tx) error {
				if _, _, err := a.aplicar(tx, m); err != nil {
					return err
				}
				_, err := acertarDono(tx, m)
				return err
			}); err != nil {
				t.Error(err)
			}
		}
		trava.RUnlock()
		<-fim
		f, err := a.abrirBlob(id, 0)
		if err != nil {
			t.Errorf("%s: conteúdo em uso apagado: %v", nome, err)
			continue
		}
		f.Close()
	}
}

// O vigente some e acertarVigente o refaz. No meio, entre as leituras e a
// troca, chega uma gravação ou um marcador que já tinha número.
func TestAcertarVigente(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	a, b := nos[0], nos[1]
	for _, c := range []struct{ k, meio, quer string }{
		{"nada", "", "dois"},
		{"gravou", "grava", "novo"},
		{"marcou", "marca", "NoSuchKey"},
		{"apagou", "apaga", "um"},
		{"marcador", "", "NoSuchKey"}, // o próprio marcador é a versão mais nova
	} {
		a.por(t, c.k, "um")
		v2 := a.por(t, c.k, "dois")
		v3 := a.por(t, c.k, "tres")
		if c.k == "marcador" {
			a.apagar(t, c.k, "")
		}
		// A v3 é apagada por um servidor que cai antes de acertar o vigente.
		x, err := a.c.lerVersao(ctx, "bal", c.k, v3)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.c.espalhar(ctx, &Meta{B: bVersoes, K: chaveVersao("bal", c.k, v3), V: versaoTroca(proximaVersao(nil)), Vid: v3, Seq: x.seq(), Del: true}, a.c.donos("bal", c.k)); err != nil {
			t.Fatal(err)
		}
		if c.k == "marcador" {
			for _, n := range nos {
				if err := n.c.arm.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(bktMeta).Delete(chaveIdx("bal", c.k)) }); err != nil {
					t.Fatal(err)
				}
			}
		}
		novo := &Meta{B: "bal", K: c.k, V: proximaVersao(nil), Marca: true, Mod: time.Now().UnixMilli()}
		if c.meio == "grava" {
			id := hexAleatorio(16)
			for _, n := range nos {
				sha, _, err := n.c.arm.gravarBlob(id, bytes.NewReader(make([]byte, tamCifrado(0))), "")
				if err != nil {
					t.Fatal(err)
				}
				novo.Sha = sha
			}
			novo.Blob, novo.Marca = id, false
		}
		novo.numerar(versAtivo)
		var feito atomic.Bool
		f := func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/i/confirmar" && !feito.Swap(true) {
				switch c.meio {
				case "grava", "marca":
					if err := a.c.espalhar(ctx, novo, a.c.donos("bal", c.k)); err != nil {
						t.Error(err)
					}
				case "apaga":
					a.apagar(t, c.k, v2)
				}
			}
			return false
		}
		nos[2].filtro.Store(&f)
		if err := b.c.acertarVigente(ctx, "bal", c.k, ""); err != nil {
			t.Fatal(c.k, err)
		}
		nos[2].filtro.Store(nil)
		for range 2 {
			if c.meio == "grava" {
				if vig, err := b.c.registro(ctx, "bal", c.k); err != nil || vig.Vid != novo.Vid {
					t.Fatal("gravação nova desfeita", vig, err)
				}
			} else {
				espera(t, b.le(c.k, ""), c.quer)
			}
			espera(t, b.le(c.k, v3), "NoSuchVersion")
			concorda(t, nos, c.k)
			antes, _ := b.c.registro(ctx, "bal", c.k)
			if err := b.c.acertarVigente(ctx, "bal", c.k, ""); err != nil {
				t.Fatal(c.k, err)
			}
			if dep, _ := b.c.registro(ctx, "bal", c.k); dep.V != antes.V {
				t.Fatal(c.k, "mexeu no que estava certo")
			}
			repararTodos(t, nos)
		}
	}
}
