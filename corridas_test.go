package main

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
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
						n.apagarObjeto(ctx, "bal", k, "")
					case 3:
						var vs []string
						n.c.listarVersoes(ctx, "bal", k, "", "", "", func(_ string, m *Meta, _ bool) bool {
							vs = append(vs, m.versaoS3())
							return len(vs) == 4
						})
						if len(vs) > 0 {
							n.apagarObjeto(ctx, "bal", k, vs[rand.Intn(len(vs))])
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
