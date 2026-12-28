package main

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Corridas que já perderam dados ou deixaram um objeto fora de alcance.

// concorda confere que o GET, a lista de versões e todos os servidores
// apontam para a mesma versão.
func concorda(t *testing.T, nos []*noTeste, k string) {
	t.Helper()
	l, _, _ := nos[0].lista(t, k, "", "", "", 1)
	vig, err := nos[0].c.registro(context.Background(), "bal", k)
	if err != nil {
		t.Fatal(err)
	}
	quer := ""
	if vig.vivo() {
		quer = k + " " + vig.versaoS3() + "*"
		if vig.Marca {
			quer += "-"
		}
	}
	espera(t, strings.Join(l, ""), quer)
	for _, n := range nos[1:] {
		espera(t, n.le(k, ""), nos[0].le(k, ""))
	}
}

func TestDuasExclusoesDeVersao(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	a, b := nos[0], nos[1]
	a.por(t, "k", "um")
	v2, v3 := a.por(t, "k", "dois"), a.por(t, "k", "tres")
	// b já leu que a v3 é a vigente quando a apaga a v3 e promove a v2.
	_, err := b.c.excluirVersao(context.Background(), "bal", "k", v2, func(m *Meta) error {
		if v, _ := a.c.registro(context.Background(), "bal", "k"); v.Vid == v3 {
			a.apagar(t, "k", v3)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	espera(t, a.le("k", ""), "um") // antes de qualquer reparo
	espera(t, a.le("k", v2), "NoSuchVersion")
	repararTodos(t, nos)
	espera(t, a.le("k", v2), "NoSuchVersion")
	concorda(t, nos, "k")
	integro(t, nos)
}

func TestReservadaPerdeAVez(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	a, b := nos[0], nos[1]
	m := &Meta{B: "bal", K: "k"}
	if err := a.c.reservar(ctx, m); err != nil {
		t.Fatal(err)
	}
	r := b.por(t, "k", "rapida")
	// a já leu a rápida como vigente quando b a apaga de vez.
	if err := a.c.gravar(ctx, m, strings.NewReader("lenta"), 5, func(*Meta) error { b.apagar(t, "k", r); return nil }); err != nil {
		t.Fatal(err)
	}
	espera(t, b.le("k", ""), "lenta")
	espera(t, b.le("k", r), "NoSuchVersion")
	repararTodos(t, nos)
	concorda(t, nos, "k")
	integro(t, nos)
}

// Acertar o vigente não desfaz um marcador nem uma gravação que chegou no meio.
func TestAcertoRespeitaOQueEMaisNovo(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	a, b := nos[0], nos[1]
	for _, k := range []string{"marcado", "regravado"} {
		a.por(t, k, "um")
		v2, v3 := a.por(t, k, "dois"), a.por(t, k, "tres")
		_, err := b.c.excluirVersao(context.Background(), "bal", k, v2, func(*Meta) error {
			a.apagar(t, k, v3)
			if k == "marcado" {
				a.apagar(t, k, "")
			} else {
				a.por(t, k, "novo")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		espera(t, b.le("marcado", ""), "NoSuchKey")
		espera(t, b.le("regravado", ""), "novo")
		if l, _, _ := b.lista(t, "marcado", "", "", "", 9); len(l) != 2 || !strings.HasSuffix(l[0], "*-") {
			t.Fatal(l)
		}
		concorda(t, nos, "marcado")
		concorda(t, nos, "regravado")
		repararTodos(t, nos)
	}
	integro(t, nos)
}

// O servidor cai depois de voltar a versão anterior e antes de apagar a outra.
func TestQuedaNoMeioDaExclusao(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	a := nos[0]
	for _, k := range []string{"volta", "some"} {
		v1 := ""
		if k == "volta" {
			v1 = a.por(t, k, "um")
		}
		a.por(t, k, "dois")
		vig, _ := a.c.registro(ctx, "bal", k)
		novo := &Meta{B: "bal", K: k, V: versaoTroca(vig.V), Del: true, Mod: time.Now().UnixMilli()}
		if v1 != "" {
			ant, err := a.c.lerVersao(ctx, "bal", k, v1)
			if err != nil {
				t.Fatal(err)
			}
			v := novo.V
			novo = ant
			novo.V, novo.VCop = v, ant.V
		}
		if err := a.c.espalhar(ctx, novo, a.c.donos("bal", k)); err != nil {
			t.Fatal(err)
		}
	}
	repararTodos(t, nos)
	// A exclusão não foi confirmada a ninguém: vale o estado de antes dela.
	for _, k := range []string{"volta", "some"} {
		espera(t, a.le(k, ""), "dois")
		concorda(t, nos, k)
	}
	integro(t, nos)
}

func TestConteudoAdotadoNaoSome(t *testing.T) {
	a := subirTeste(t, 3, 3)[0].c.arm
	novo := func(k string) *Meta {
		id := hexAleatorio(16)
		sha, _, err := a.gravarBlob(id, bytes.NewReader(make([]byte, tamCifrado(5))), "")
		if err != nil {
			t.Fatal(err)
		}
		m := &Meta{B: "bal", K: k, V: proximaVersao(nil), Blob: id, Tam: 5, Sha: sha}
		if err := a.confirmar(m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	// A remoção foi decidida em uma transação, e outra adotou o conteúdo antes dela.
	m := novo("k")
	a.apagarBlob(m.Blob)
	if _, err := a.abrirBlob(m.Blob, 0); err != nil {
		t.Fatal("apagou conteúdo em uso")
	}
	// O mesmo com as duas transações disputando de verdade.
	for i := range 150 {
		o := novo(fmt.Sprint("k", i))
		x := &Meta{B: "bal", K: o.K, V: proximaVersao(o)}
		x.numerar(versAtivo)
		var wg sync.WaitGroup
		wg.Add(2)
		var err error
		go func() { defer wg.Done(); a.confirmar(x) }()
		go func() { defer wg.Done(); err = a.confirmar(o.comoVersao()) }()
		wg.Wait()
		p, _ := a.caminho(o.Blob)
		if _, e := os.Stat(p); err == nil && e != nil {
			t.Fatalf("rodada %d: versão registrada, arquivo apagado", i)
		}
	}
}

// Conteúdos mudam de disco enquanto são adotados e soltos por registros.
func TestPoraoDisputaConteudo(t *testing.T) {
	a := subirTeste(t, 3, 3)[0].c.arm
	if err := a.prepararPorao(t.TempDir(), 0); err != nil {
		t.Fatal(err)
	}
	a.p.ritmo = 0
	for i := range 150 {
		k, id := fmt.Sprint("k", i), hexAleatorio(16)
		sha, _, err := a.gravarBlob(id, bytes.NewReader(make([]byte, tamCifrado(5))), "")
		if err != nil {
			t.Fatal(err)
		}
		o := &Meta{B: "bal", K: k, V: proximaVersao(nil), Blob: id, Tam: 5, Sha: sha}
		if err := a.confirmar(o); err != nil {
			t.Fatal(err)
		}
		x := &Meta{B: "bal", K: k, V: proximaVersao(o)}
		x.numerar(versAtivo)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); a.mover(id, true); a.trocarCopia(id) }()
		go func() { defer wg.Done(); a.confirmar(x) }()
		go func() { defer wg.Done(); err = a.confirmar(o.comoVersao()) }()
		wg.Wait()
		d, e := a.donoDoBlob(id)
		if e != nil {
			t.Fatal(e)
		}
		_, e = a.abrirBlob(id, 0)
		if err == nil && (d == nil || e != nil) {
			t.Fatalf("rodada %d: versão registrada sem conteúdo: %v", i, e)
		}
		if d == nil && e == nil {
			t.Fatalf("rodada %d: sobrou conteúdo sem dono", i)
		}
	}
}

func TestMudancasSimultaneasNoBalde(t *testing.T) {
	ctx := context.Background()
	for _, q := range []int{1, 3} {
		t.Run(fmt.Sprint(q), func(t *testing.T) {
			nos := subirTeste(t, q, q)
			// A outra mudança chega depois da leitura e antes da gravação.
			fim := make(chan error, 1)
			var uma sync.Once
			err := nos[0].mudarBalde(ctx, "bal", func(b *Balde) {
				uma.Do(func() {
					go func() {
						fim <- nos[q-1].mudarBalde(ctx, "bal", func(b *Balde) { b.Versoes = versAtivo }, nil, 0)
					}()
					select {
					case e := <-fim:
						fim <- e
					case <-time.After(300 * time.Millisecond): // com um servidor, ela espera a vez
					}
				})
				b.Publico = true
			}, nil, 0)
			if e := <-fim; err != nil || e != nil {
				t.Fatal(err, e)
			}
			b, err := nos[0].lerBalde(ctx, "bal")
			if err != nil || !b.Publico || b.Versoes != versAtivo {
				t.Fatalf("mudança confirmada se perdeu: %+v %v", b, err)
			}
			var wg sync.WaitGroup
			for i := range 24 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := nos[i%q].mudarBalde(ctx, "bal", func(b *Balde) {
						b.Cors = append(b.Cors, RegraCors{ID: fmt.Sprint(i)})
					}, nil, 0); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
			b, err = nos[0].lerBalde(ctx, "bal")
			tem := map[string]bool{} // uma mudança pode entrar duas vezes, mas nunca sumir
			if err == nil {
				for _, r := range b.Cors {
					tem[r.ID] = true
				}
			}
			if len(tem) != 24 || b.Versoes != versAtivo {
				t.Fatal("mudanças perdidas", len(tem), err)
			}
		})
	}
}

// Gravações, marcadores e exclusões ao acaso, com um servidor que sai e volta.
func TestMassaDeVersoes(t *testing.T) {
	ctx := context.Background()
	for rod := range 6 {
		nos := subirTeste(t, 3, 3)
		for i := range 4 {
			nos[0].por(t, fmt.Sprint("k", i), "antigo")
		}
		versionar(t, nos, versAtivo)
		var wg sync.WaitGroup
		for w := range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				n := nos[w%2]
				for i := range 14 {
					if w == 0 && i%5 == 2 {
						nos[2].fora.Store(!nos[2].fora.Load())
						nos[1].c.reparar(ctx)
					}
					k := fmt.Sprint("k", rand.Intn(4))
					switch rand.Intn(4) {
					case 0, 1:
						s := fmt.Sprint(rod, w, i)
						m := &Meta{B: "bal", K: k}
						if i%2 == 0 {
							n.c.reservar(ctx, m)
						}
						n.c.gravar(ctx, m, strings.NewReader(s), int64(len(s)), nil)
					case 2:
						n.apagarObjeto(ctx, "bal", k, "", false)
					case 3:
						var vs []string
						n.c.listarVersoes(ctx, "bal", k, "", "", "", func(_ string, m *Meta, _ bool) bool {
							vs = append(vs, m.versaoS3())
							return len(vs) == 4
						})
						if len(vs) > 0 {
							n.apagarObjeto(ctx, "bal", k, vs[rand.Intn(len(vs))], false)
						}
					}
				}
			}()
		}
		wg.Wait()
		nos[2].fora.Store(false)
		repararTodos(t, nos)
		for i := range 4 {
			concorda(t, nos, fmt.Sprint("k", i))
		}
		for i, n := range nos {
			a := n.c.arm
			a.percorrer(100, func(ms []*Meta) error {
				for _, m := range ms {
					if !m.Del && m.Blob != "" {
						f, err := a.abrirBlob(m.Blob, 0)
						if err != nil {
							t.Fatalf("rodada %d, servidor %d: %q sem conteúdo", rod, i, m.B+"/"+m.K)
						}
						f.Close()
					}
				}
				return nil
			})
		}
	}
}

// A "null" nova chega enquanto outro servidor apaga a "null" velha: a exclusão
// vale só para a que foi lida.
func TestNullNovaDuranteExclusao(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	nos[0].por(t, "k", "um")
	versionar(t, nos, versSuspenso)
	nos[0].por(t, "k", "velha")
	if _, err := nos[1].c.excluirVersao(context.Background(), "bal", "k", vidNulo, func(*Meta) error { nos[0].por(t, "k", "nova"); return nil }); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		espera(t, nos[2].le("k", ""), "nova")
		espera(t, nos[2].le("k", vidNulo), "nova")
		concorda(t, nos, "k")
		repararTodos(t, nos)
	}
	integro(t, nos)
}

// Uma gravação já numerada, confirmada enquanto outro servidor troca o
// vigente, nunca deixa de ser a vigente, nem por um instante.
func TestTrocaNaoEscondeGravacao(t *testing.T) {
	ctx := context.Background()
	for _, caso := range []string{"voltarAnterior", "acertarVigente"} {
		nos := subirTeste(t, 3, 3)
		versionar(t, nos, versAtivo)
		a, b := nos[0], nos[1]
		a.por(t, "k", "")
		a.por(t, "k", "")
		v3 := a.por(t, "k", "")
		if caso == "acertarVigente" { // quem apagou a v3 caiu antes de acertar o vigente
			x, err := a.c.lerVersao(ctx, "bal", "k", v3)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.c.espalhar(ctx, &Meta{B: bVersoes, K: chaveVersao("bal", "k", v3), V: versaoTroca(x.V), Vid: v3, Seq: x.seq(), Del: true}, a.c.donos("bal", "k")); err != nil {
				t.Fatal(err)
			}
		}
		w := &Meta{B: "bal", K: "k", V: proximaVersao(nil), Mod: time.Now().UnixMilli()}
		w.numerar(versAtivo)
		fora := func() bool {
			v, err := a.c.registro(ctx, "bal", "k")
			return err != nil || v == nil || v.Vid != w.Vid
		}
		// Os dois outros servidores seguram a resposta até w estar gravada:
		// assim ela sempre chega entre a leitura de b e a troca que ele faz.
		var uma sync.Once
		var feito, ruim atomic.Bool
		f := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/i/meta" && strings.HasSuffix(r.URL.Query().Get("k"), "\x00null") {
				uma.Do(func() {
					if err := a.c.espalhar(ctx, w, a.c.donos("bal", "k")); err != nil {
						t.Error(err)
					}
					feito.Store(true)
				})
			} else if r.URL.Path == "/i/listar" && feito.Load() && fora() {
				ruim.Store(true)
			}
			return false
		}
		nos[0].filtro.Store(&f)
		nos[2].filtro.Store(&f)
		var err error
		if caso == "acertarVigente" {
			err = b.c.acertarVigente(ctx, "bal", "k", "")
		} else {
			_, err = b.c.excluirVersao(ctx, "bal", "k", v3, nil)
		}
		nos[0].filtro.Store(nil)
		nos[2].filtro.Store(nil)
		if err != nil || !feito.Load() {
			t.Fatal(caso, err, feito.Load())
		}
		if ruim.Load() || fora() {
			t.Errorf("%s: gravação confirmada saiu do lugar (no meio: %v, no fim: %v)", caso, ruim.Load(), fora())
		}
	}
}

// Quem reservou o número há tempos e perdeu a vez para uma versão já apagada
// não esconde a gravação que chega enquanto ele publica.
func TestReservadaNaoEscondeGravacao(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	a, b := nos[0], nos[1]
	m := &Meta{B: "bal", K: "k"}
	if err := a.c.reservar(ctx, m); err != nil {
		t.Fatal(err)
	}
	b.apagar(t, "k", b.por(t, "k", "rapida"))
	if err := a.c.gravar(ctx, m, strings.NewReader("lenta"), 5, func(*Meta) error { b.por(t, "k", "nova"); return nil }); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		espera(t, b.le("k", ""), "nova")
		espera(t, b.le("k", m.Vid), "lenta")
		concorda(t, nos, "k")
		repararTodos(t, nos)
	}
	integro(t, nos)
}

// Uma gravação recusada por falta de maioria pode ter ficado em um servidor só.
// Apagá-la precisa valer também lá, ou o reparo a traria de volta.
func TestApagarVersaoDaMinoria(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	so := nos[2]
	confirma := func(k string, versionada bool) {
		t.Helper()
		id := hexAleatorio(16)
		m := &Meta{B: "bal", K: k, V: proximaVersao(nil), Blob: id, Tam: 1}
		sha, _, err := so.c.arm.gravarBlob(id, bytes.NewReader(make([]byte, tamCifrado(m.Tam))), "")
		if err != nil {
			t.Fatal(err)
		}
		m.Sha = sha
		if versionada {
			m.numerar(versAtivo)
		}
		if err := so.c.arm.confirmar(m); err != nil {
			t.Fatal(err)
		}
	}
	confirma("antigo", false) // de antes do versionamento: é a "null"
	versionar(t, nos, versAtivo)
	nos[0].por(t, "k", "um")
	confirma("k", true)
	confirma("sozinha", true)
	for _, k := range []string{"antigo", "k", "sozinha"} {
		vig, err := so.c.arm.meta("bal", k)
		if err != nil || !vig.vivo() {
			t.Fatal(k, vig, err)
		}
		vid := vig.versaoS3()
		// O servidor que a tem demora: a maioria responde antes dele.
		f := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/i/meta" {
				time.Sleep(200 * time.Millisecond)
			}
			return false
		}
		so.filtro.Store(&f)
		x, err := nos[0].c.excluirVersao(ctx, "bal", k, vid, nil)
		so.filtro.Store(nil)
		if err != nil || x == nil {
			t.Fatal(k, "a versão existe em um servidor e não foi achada", err)
		}
		// Apagar de novo, ou apagar o que nunca existiu, continua sem erro.
		for _, v := range []string{vid, novoVid(1)} {
			if x, err := nos[0].c.excluirVersao(ctx, "bal", k, v, nil); err != nil || x != nil {
				t.Fatal(k, x, err)
			}
		}
		repararTodos(t, nos)
		for _, n := range nos {
			espera(t, n.le(k, vid), "NoSuchVersion")
		}
	}
	for _, n := range nos {
		espera(t, n.le("k", ""), "um")
		espera(t, n.le("antigo", ""), "NoSuchKey")
		espera(t, n.le("sozinha", ""), "NoSuchKey")
	}
	integro(t, nos)
}

// A configuração de um balde vale pelo prazo do cache a partir do início da
// leitura: uma leitura demorada pode trazer um valor que já mudou.
func TestCacheDoBaldeContaALeitura(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	a := nos[0]
	a.baldes.ttl = 300 * time.Millisecond
	f := func(_ http.ResponseWriter, r *http.Request) bool {
		time.Sleep(400 * time.Millisecond)
		return false
	}
	nos[1].filtro.Store(&f)
	nos[2].filtro.Store(&f)
	if _, err := a.balde(context.Background(), "bal"); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.baldes.pegar("bal"); ok {
		t.Fatal("o cache guardou uma leitura já vencida")
	}
	nos[1].filtro.Store(nil)
	nos[2].filtro.Store(nil)
	a.baldes.ttl = time.Minute
	if _, err := a.balde(context.Background(), "bal"); err != nil {
		t.Fatal(err)
	}
	if _, ok := a.baldes.pegar("bal"); !ok {
		t.Fatal("o cache não guardou nada")
	}
}

// Enquanto o versionamento é ligado, um servidor já grava versões e outro ainda
// se lembra do balde sem ele.
func TestLigarComCacheVelho(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	a, b := nos[0], nos[1]
	a.por(t, "apaga", "um")
	a.por(t, "grava", "um")
	b.baldes.ttl = time.Minute
	if _, err := b.balde(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	if err := a.mudarBalde(ctx, "bal", func(b *Balde) { b.Versoes = versAtivo }, nil, 0); err != nil {
		t.Fatal(err)
	}
	v1, v2 := a.por(t, "apaga", "dois"), a.por(t, "grava", "dois")
	b.apagar(t, "apaga", "")
	b.por(t, "grava", "tres")
	for range 2 {
		for _, n := range nos {
			espera(t, n.le("apaga", ""), "NoSuchKey")
			espera(t, n.le("apaga", v1), "dois")
			espera(t, n.le("apaga", vidNulo), "um")
			espera(t, n.le("grava", ""), "tres")
			espera(t, n.le("grava", v2), "dois")
		}
		concorda(t, nos, "apaga")
		concorda(t, nos, "grava")
		repararTodos(t, nos)
	}
	integro(t, nos)
}

// O servidor com cache velho já leu o objeto sem versão quando outro grava a
// primeira versão, etiqueta ou copia o antigo para _versoes. O DELETE que
// termina depois disso não pode ser desfeito pelo reparo.
func TestExclusaoTerminaDepoisDeLigar(t *testing.T) {
	ctx := context.Background()
	for nome, meio := range map[string]func(t *testing.T, a *noTeste){
		"grava":    func(t *testing.T, a *noTeste) { a.por(t, "k", "dois") },
		"etiqueta": func(t *testing.T, a *noTeste) { a.poe(t, "k", "", "e", "1") },
		"copia": func(t *testing.T, a *noTeste) {
			m, err := a.c.registro(ctx, "bal", "k")
			if err != nil {
				t.Fatal(err)
			}
			if err := a.c.espalhar(ctx, m.comoVersao(), a.c.donos("bal", "k")); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(nome, func(t *testing.T) {
			nos := subirTeste(t, 3, 3)
			a, b := nos[0], nos[1]
			a.por(t, "k", "um")
			b.baldes.ttl = time.Minute
			if _, err := b.balde(ctx, "bal"); err != nil {
				t.Fatal(err)
			}
			if err := a.mudarBalde(ctx, "bal", func(x *Balde) { x.Versoes = versAtivo }, nil, 0); err != nil {
				t.Fatal(err)
			}
			m := &Meta{B: "bal", K: "k", Del: true, Mod: time.Now().UnixMilli()}
			if err := b.c.publicar(ctx, m, b.c.donos("bal", "k"), func(*Meta) error { meio(t, a); return nil }); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				for _, n := range nos {
					espera(t, n.le("k", ""), "NoSuchKey")
					espera(t, n.le("k", vidNulo), "um")
				}
				concorda(t, nos, "k")
				repararTodos(t, nos)
			}
			integro(t, nos)
		})
	}
}
