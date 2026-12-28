package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// falhar faz em n uma operação que os outros não confirmam: fica só a sobra.
func (n *noTeste) falhar(t *testing.T, outros []*noTeste, op, k string) {
	t.Helper()
	ctx := context.Background()
	for _, o := range outros {
		o.filtro.Store(negar("/i/confirmar"))
	}
	defer func() {
		for _, o := range outros {
			o.filtro.Store(nil)
		}
	}()
	var err error
	switch op {
	case "gravar", "gravar e apagar a null":
		err = n.c.gravar(ctx, &Meta{B: "bal", K: k}, strings.NewReader("falhou"), 6, nil)
		if op != "gravar" && err != nil {
			m, e := n.c.arm.meta("bal", k)
			if e != nil {
				t.Fatal(e)
			}
			if err = n.c.espalhar(ctx, lapide(m), n.c.donos("bal", k)); err != nil {
				return
			}
		}
	case "apagar":
		err = n.c.apagar(ctx, "bal", k)
	case "apagar a null":
		_, err = n.apagarObjeto(ctx, "bal", k, vidNulo, false)
	}
	if err == nil {
		t.Fatal("não falhou:", op, k)
	}
}

// lapide é a exclusão definitiva de m, como a de um balde sem trava.
func lapide(m *Meta) *Meta {
	v := m.comoVersao()
	return &Meta{B: v.B, K: v.K, V: versaoTroca(v.V), Vid: v.Vid, Seq: v.Seq, Del: true, Mod: time.Now().UnixMilli()}
}

// noDisco diz quantos servidores guardam a versão com aquela ordem.
func noDisco(t *testing.T, nos []*noTeste, k, vid string, seq int64) (q int) {
	t.Helper()
	for _, n := range nos {
		for _, id := range [][2]string{{bVersoes, chaveVersao("bal", k, vid)}, {"bal", k}} {
			m, err := n.c.arm.meta(id[0], id[1])
			if err != nil {
				t.Fatal(err)
			}
			if m.vivo() && m.versaoS3() == vid && m.seq() == seq {
				q++
				break
			}
		}
	}
	return
}

// O que falhou antes da trava ficou em um ou dois servidores, e volta depois dela:
// nem uma gravação, nem um pedido de exclusão, nem o reparo tiram a "null" travada.
func TestSobraNaoTiraATravada(t *testing.T) {
	ctx := context.Background()
	travas := map[string]func(*Trava, time.Time) error{
		"COMPLIANCE": reterAte(modoConf, daqui(48*time.Hour), false),
		"GOVERNANCE": reterAte(modoGov, daqui(48*time.Hour), false),
		"guarda":     guarda("ON"),
	}
	for _, onde := range []struct {
		nome       string
		n, sobras  int
		menos      []int // a lista enquanto a trava é posta
		copias     int   // quando todos voltam
		fixa       bool  // a lista não muda
		semTravada bool  // e os donos de alguns são só os que têm a sobra
		suspenso   bool  // a sobra ocupa também o lugar da "null" em _versoes
	}{
		{nome: "um retirado", n: 3, sobras: 1, menos: []int{1, 2}, copias: 3},
		{nome: "um retirado, com 2 cópias", n: 3, sobras: 1, menos: []int{1, 2}, copias: 2},
		{nome: "dois retirados", n: 4, sobras: 2, menos: []int{2, 3}, copias: 2, semTravada: true},
		{nome: "um retirado, suspenso", n: 3, sobras: 1, menos: []int{1, 2}, copias: 3, suspenso: true},
		{nome: "dois retirados, suspenso", n: 4, sobras: 2, menos: []int{2, 3}, copias: 2, semTravada: true, suspenso: true},
		{nome: "lista fixa", n: 3, sobras: 1, fixa: true},
	} {
		for _, sobra := range []string{"gravar", "apagar", "apagar a null", "gravar e apagar a null"} {
			for modo, trava := range travas {
				for _, op := range []string{"nada", "gravar", "apagar a null", "travar a null"} {
					if (op == "gravar" || op == "travar a null") && modo != "COMPLIANCE" || onde.fixa && sobra != "apagar" {
						continue // com a lista fixa, a trava espera o reparo levar as outras sobras
					}
					t.Run(strings.Join([]string{onde.nome, sobra, modo, op}, "/"), func(t *testing.T) {
						t.Parallel()
						g := novoGrupo(t, onde.n)
						todos := []int{0, 1, 2, 3}[:onde.n]
						nos := g.ligar(3, todos...)
						if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
							t.Fatal(err)
						}
						if onde.suspenso {
							versionar(t, nos, versSuspenso)
						}
						assentar(t, nos)
						var ks []string
						for i := range 24 {
							k := fmt.Sprint("k", i)
							if d := nos[0].c.donos("bal", k); onde.sobras == 2 && !(slices.Contains(d, nos[0].c.nos[0]) && slices.Contains(d, nos[0].c.nos[1])) {
								continue
							}
							if ks = append(ks, k); len(ks) > 4 {
								break
							}
						}
						for _, k := range ks {
							nos[1].por(t, k, "travada")
							nos[0].falhar(t, nos[1:], sobra, k)
							if onde.sobras == 2 { // o segundo recebeu, e a resposta se perdeu
								for _, id := range [][2]string{{"bal", k}, {bVersoes, chaveVersao("bal", k, vidNulo)}} {
									if m, err := nos[0].c.arm.meta(id[0], id[1]); err != nil {
										t.Fatal(err)
									} else if m != nil {
										if err := nos[0].c.entregar(ctx, nos[0].c.nos[1], m); err != nil {
											t.Fatal(err)
										}
									}
								}
							}
						}
						if !onde.fixa {
							nos = g.ligar(2, onde.menos...)
						}
						travarBalde(t, nos, RegraTrava{})
						if !onde.fixa {
							assentar(t, nos)
						}
						seqs := map[string]int64{}
						ult := nos[len(nos)-1]
						for _, k := range ks {
							err := errQuorum
							for i := 0; err != nil && i < 40; i++ {
								err = ult.c.mudarTrava(ctx, "bal", k, vidNulo, trava)
							}
							if err == nil {
								m, e := ult.lerObjeto(ctx, "bal", k, vidNulo)
								if e != nil {
									continue // lista fixa: a leitura viu a sobra
								}
								seqs[k] = m.seq()
							} else if !onde.fixa {
								t.Fatal(k, err)
							}
						}
						if len(seqs) == 0 {
							t.Skip("nenhuma foi travada")
						}
						if !onde.fixa {
							nos = g.ligar(onde.copias, todos...)
						}
						i, soSobra := 0, 0
						for k := range seqs {
							n := nos[i%len(nos)]
							i++
							if d := n.c.donos("bal", k); onde.semTravada && !slices.Contains(d, n.c.nos[2]) && !slices.Contains(d, n.c.nos[3]) {
								soSobra++
							}
							switch op {
							case "gravar": // pode dar 503
								n.c.gravar(ctx, &Meta{B: "bal", K: k}, strings.NewReader("depois"), 6, nil)
							case "apagar a null":
								n.apagarObjeto(ctx, "bal", k, vidNulo, false)
							case "travar a null": // pode ser a sobra que se lê
								n.c.mudarTrava(ctx, "bal", k, vidNulo, guarda("ON"))
							}
						}
						if onde.semTravada && soSobra == 0 {
							t.Fatal("nenhum caso com a sobra em todos os donos")
						}
						assentar(t, nos)
						assentar(t, nos)
						for k, seq := range seqs {
							q := noDisco(t, nos, k, vidNulo, seq)
							if q == 0 {
								t.Errorf("%s: a versão travada sumiu", k)
							}
							reg, err := nos[0].c.registro(ctx, bTravas, chaveVersao("bal", k, vidNulo))
							if err != nil || !reg.vivo() {
								t.Fatal(k, reg, err)
							}
							if x, err := reg.lerTrava(); err != nil || x.Seq != seq || x.Apagada {
								t.Errorf("%s: a trava passou para outro conteúdo: %+v %v", k, x, err)
							}
							if q < g.copias {
								t.Errorf("%s: só %d cópias da travada", k, q)
							}
							for _, n := range nos {
								espera(t, n.le(k, vidNulo), "travada")
								espera(t, n.exclui(k, vidNulo, false), "AccessDenied")
							}
						}
					})
				}
			}
		}
	}
}

// A sobra de uma gravação pode ter ficado só como versão, sem ser a vigente. Os donos
// da travada não a aceitam como "null", e isso não pode segurar a mudança.
func TestSobraNaoSeguraAMudanca(t *testing.T) {
	ctx := context.Background()
	for _, com := range [][]int{{2}, {1, 2}} {
		t.Run(fmt.Sprint(com), func(t *testing.T) {
			g := novoGrupo(t, 4)
			nos := g.ligar(3, 0, 1, 2, 3)
			if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
				t.Fatal(err)
			}
			assentar(t, nos)
			var ks []string
			for i := 0; len(ks) < 3; i++ {
				if k := fmt.Sprint("k", i); !slices.Contains(nos[0].c.donos("bal", k), nos[0].c.nos[3]) {
					ks = append(ks, k)
				}
			}
			for _, k := range ks {
				nos[0].por(t, k, "travada")
				nos[2].falhar(t, []*noTeste{nos[0], nos[1], nos[3]}, "gravar", k)
				m, err := nos[2].c.arm.meta("bal", k)
				if err != nil {
					t.Fatal(err)
				}
				for _, i := range com {
					if err := nos[2].c.entregar(ctx, nos[2].c.nos[i], m.comoVersao()); err != nil {
						t.Fatal(err)
					}
				}
				for _, i := range com {
					x, err := nos[i].c.arm.meta("bal", k)
					if err != nil {
						t.Fatal(err)
					}
					if err := nos[i].c.arm.descartar("bal", k, x.V); err != nil {
						t.Fatal(err)
					}
				}
			}
			nos = g.ligar(2, 0, 3)
			travarBalde(t, nos, RegraTrava{})
			assentar(t, nos)
			seqs := map[string]int64{}
			for _, k := range ks {
				nos[0].travar(t, k, vidNulo, reterAte(modoConf, daqui(48*time.Hour), false))
				m, err := nos[0].lerObjeto(ctx, "bal", k, vidNulo)
				if err != nil {
					t.Fatal(err)
				}
				seqs[k] = m.seq()
			}
			nos = g.ligar(3, 0, 1, 2, 3)
			assentar(t, nos)
			for _, k := range ks {
				if q := noDisco(t, nos, k, vidNulo, seqs[k]); q != 3 {
					t.Errorf("%s: %d cópias da travada", k, q)
				}
				// Uma versão que sai devolve o lugar à mais nova, que é a sobra.
				v := nos[0].por(t, k, "nova")
				espera(t, nos[0].exclui(k, v, false), "")
				espera(t, nos[0].le(k, ""), "falhou")
				espera(t, nos[0].le(k, vidNulo), "travada")
			}
			assentar(t, nos)
		})
	}
}

// Os donos voltam com a sobra de um PUT, e os que têm a travada saem um a um: a cada
// mudança terminada, todos os donos têm a travada, e a sobra virou outra versão.
func TestTravadaChegaATodosOsDonos(t *testing.T) {
	ctx := context.Background()
	for _, est := range []string{"", versSuspenso} {
		for _, copias := range []int{3, 2} {
			t.Run(fmt.Sprintf("%q com %d cópias", est, copias), func(t *testing.T) {
				t.Parallel()
				g := novoGrupo(t, 4)
				nos := g.ligar(3, 0, 1, 2, 3)
				if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
					t.Fatal(err)
				}
				if est != "" {
					versionar(t, nos, est)
				}
				assentar(t, nos)
				velhos := copias - 1
				seqs, sobras := map[string]int64{}, map[string]int64{}
				for i := 0; len(seqs) < 8; i++ {
					k := fmt.Sprint("k", i)
					if d := nos[0].c.donos("bal", k); !slices.Contains(d, nos[0].c.nos[0]) || !slices.Contains(d, nos[0].c.nos[1]) {
						continue
					}
					nos[3].por(t, k, "travada")
					nos[0].falhar(t, nos[1:], "gravar", k)
					m, err := nos[0].c.arm.meta("bal", k)
					if err != nil {
						t.Fatal(err)
					}
					if velhos == 2 {
						if err := nos[0].c.entregar(ctx, nos[0].c.nos[1], m); err != nil {
							t.Fatal(err)
						}
					}
					seqs[k], sobras[k] = 0, m.seq()
				}
				nos = g.ligar(2, []int{0, 1, 2, 3}[velhos:]...)
				travarBalde(t, nos, RegraTrava{})
				assentar(t, nos)
				for k := range seqs {
					nos[0].travar(t, k, vidNulo, reterAte(modoConf, daqui(48*time.Hour), false))
					m, err := nos[0].lerObjeto(ctx, "bal", k, vidNulo)
					if err != nil {
						t.Fatal(err)
					}
					seqs[k] = m.seq()
				}
				listas := [][]int{{0, 1, 2, 3}, {0, 1, 3}, {0, 1}}
				if copias == 2 {
					listas = [][]int{{0, 1, 2, 3}, {0, 1, 2}, {0, 1}}
				}
				for _, l := range listas {
					nos = g.ligar(min(copias, len(l)), l...)
					assentar(t, nos)
					var levados atomic.Int64
					conta := func(_ http.ResponseWriter, r *http.Request) bool {
						if strings.HasPrefix(r.URL.Path, "/i/blob") && r.Method != "GET" {
							levados.Add(1)
						}
						return false
					}
					for _, n := range nos {
						n.filtro.Store(&conta)
					}
					repararTodos(t, nos)
					if q := levados.Load(); q != 0 {
						t.Errorf("%v: com tudo no lugar, o reparo levou %d conteúdos", l, q)
					}
					for k, seq := range seqs {
						if q := noDisco(t, nos, k, vidNulo, seq); q < g.copias {
							t.Errorf("%v: %s: %d cópias da travada, esperava %d", l, k, q, g.copias)
						}
						vid := inicioVid(sobras[k])
						vs, _, _ := nos[0].lista(t, k, "", "", "", 10)
						if len(vs) != 2 || !strings.HasPrefix(vs[0], k+" "+vid) || vs[1] != k+" null" {
							t.Errorf("%v: %s: versões %q", l, k, vs)
							continue
						}
						for _, n := range nos {
							espera(t, n.le(k, vidNulo), "travada")
							espera(t, n.le(k, ""), "falhou")
							espera(t, n.exclui(k, vidNulo, false), "AccessDenied")
						}
						concorda(t, nos, k)
					}
					semOrfaos(nos)
					integro(t, nos)
				}
				// A sobra sai como qualquer versão, e a travada volta a ser a vigente.
				for k := range seqs {
					vs, _, _ := nos[0].lista(t, k, "", "", "", 1)
					vid := strings.TrimRight(strings.TrimPrefix(vs[0], k+" "), "*")
					espera(t, nos[1].exclui(k, vid, false), "")
					espera(t, nos[0].le(k, ""), "travada")
					nos[0].por(t, k, "nova")
					espera(t, nos[1].le(k, ""), "nova")
				}
				assentar(t, nos)
				integro(t, nos)
			})
		}
	}
}

// O disco antigo não traz sobra nenhuma, só o conteúdo que a travada trocou enquanto
// ele estava fora: não pode impedir as gravações novas de chegarem a ele.
func TestConteudoVelhoNaoRecusaONovo(t *testing.T) {
	ctx := context.Background()
	for _, padrao := range []RegraTrava{{}, {Modo: modoGov, Dias: 1}} {
		for _, velhos := range []int{1, 2} {
			t.Run(fmt.Sprintf("%d velhos, padrão %q", velhos, padrao.Modo), func(t *testing.T) {
				t.Parallel()
				g := novoGrupo(t, 4)
				nos := g.ligar(3, 0, 1, 2, 3)
				if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
					t.Fatal(err)
				}
				var ks []string
				for i := 0; len(ks) < 8; i++ {
					k := fmt.Sprint("k", i)
					if d := nos[0].c.donos("bal", k); slices.Contains(d, nos[0].c.nos[0]) && slices.Contains(d, nos[0].c.nos[1]) {
						ks = append(ks, k)
						nos[3].por(t, k, "velha")
					}
				}
				assentar(t, nos)
				nos = g.ligar(2, []int{0, 1, 2, 3}[velhos:]...)
				assentar(t, nos)
				for _, k := range ks {
					nos[0].por(t, k, "travada")
				}
				travarBalde(t, nos, padrao)
				seqs, vids := map[string]int64{}, map[string]string{}
				for _, k := range ks {
					nos[0].travar(t, k, vidNulo, reterAte(modoConf, daqui(48*time.Hour), false))
					m, err := nos[0].lerObjeto(ctx, "bal", k, vidNulo)
					if err != nil {
						t.Fatal(err)
					}
					seqs[k], vids[k] = m.seq(), nos[0].por(t, k, "nova")
				}
				assentar(t, nos)
				for _, l := range [][]int{{0, 1, 2, 3}, {0, 1, 3}, {0, 1}} {
					nos = g.ligar(min(3, len(l)), l...)
					assentar(t, nos)
					for _, k := range ks {
						if a, b := noDisco(t, nos, k, vidNulo, seqs[k]), noDisco(t, nos, k, vids[k], seqDoVid(vids[k])); a < g.copias || b < g.copias {
							t.Errorf("%v: %s: %d cópias da travada e %d da nova, esperava %d", l, k, a, b, g.copias)
						}
						for _, n := range nos {
							espera(t, n.le(k, ""), "nova")
							espera(t, n.le(k, vidNulo), "travada")
							if n.c.presas.Load() != 0 {
								t.Error("recusados pela trava:", n.c.presas.Load())
							}
						}
						concorda(t, nos, k)
					}
					semOrfaos(nos)
					integro(t, nos)
				}
				for _, k := range ks {
					for _, n := range nos {
						n.por(t, k, "outra")
						espera(t, nos[0].le(k, ""), "outra")
					}
				}
			})
		}
	}
}

// Antes de a mudança terminar, a exclusão que falhou pode ser o que os donos têm de
// mais novo. Ela não apagou nada, e o cliente não pode ouvir que sim.
func TestExclusaoQueFalhouNaoRespondeSucesso(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 5)
	nos := g.ligar(3, 0, 1, 2, 3)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	versionar(t, nos, versSuspenso)
	assentar(t, nos)
	var ks []string
	for i := 0; len(ks) < 12; i++ {
		k := fmt.Sprint("k", i)
		if d := nos[0].c.donos("bal", k); !slices.Contains(d, nos[0].c.nos[0]) || !slices.Contains(d, nos[0].c.nos[1]) {
			continue
		}
		ks = append(ks, k)
		nos[2].por(t, k, "travada")
		m, err := nos[2].c.registro(ctx, "bal", k)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range nos[:2] {
			if err := n.c.arm.confirmar(lapide(m)); err != nil {
				t.Fatal(err)
			}
		}
	}
	nos = g.ligar(2, 2, 3)
	travarBalde(t, nos, RegraTrava{})
	assentar(t, nos)
	for i, k := range ks {
		nos[0].travar(t, k, vidNulo, []func(*Trava, time.Time) error{reterAte(modoConf, daqui(48*time.Hour), false), reterAte(modoGov, daqui(48*time.Hour), false)}[i%2])
	}
	nos = g.ligar(3, 0, 1, 2, 3, 4)
	for i, k := range ks {
		for _, n := range nos {
			n.baldes.tirar("bal")
			if s := n.exclui(k, vidNulo, false); s != "AccessDenied" {
				t.Errorf("%s: %q", k, s)
			}
			if s := n.exclui(k, vidNulo, true); i%2 == 0 && s != "AccessDenied" {
				t.Errorf("%s, com bypass: %q", k, s)
			}
		}
	}
	assentar(t, nos)
	for i, k := range ks {
		espera(t, nos[i%5].le(k, vidNulo), "travada")
	}
}

// Se a trava foi desfeita no meio, a mesma gravação pode estar aqui como "null" e
// como versão própria: tirar uma não leva o conteúdo da outra.
func TestNullSeparadaDivideOConteudo(t *testing.T) {
	for i := range 4 {
		nos := subirTeste(t, 3, 3)
		versionar(t, nos, versSuspenso)
		nos[0].por(t, "k", "uma")
		assentar(t, nos)
		a := nos[1].c.arm
		m, err := a.meta(bVersoes, chaveVersao("bal", "k", vidNulo))
		if err != nil {
			t.Fatal(err)
		}
		if i%2 == 1 { // o vigente é outro
			versionar(t, nos, versAtivo)
			nos[0].por(t, "k", "nova")
			assentar(t, nos)
		}
		p := m.propria()
		if err := a.confirmar(p); err != nil {
			t.Fatal(err)
		}
		sai, fica := p, m
		if i > 1 {
			sai, fica = m, p
		}
		if err := a.confirmar(lapide(sai)); err != nil {
			t.Fatal(err)
		}
		l, err := a.abrirBlob(fica.Blob, 0)
		if err != nil {
			t.Fatal(i, "o conteúdo se perdeu: ", err)
		}
		l.Close()
		if d, err := a.donoDoBlob(fica.Blob); err != nil || d == nil {
			t.Error(i, "conteúdo sem dono", d, err)
		}
	}
}

// Com o balde suspenso, a sobra de uma exclusão é um marcador com o id "null". Quem
// o lê antes do reparo não pode ouvir que apagou a "null": a travada volta.
func TestMarcadorQueSobrouNaoApagaANull(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 5)
	nos := g.ligar(3, 0, 1, 2)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	versionar(t, nos, versSuspenso)
	assentar(t, nos)
	for i := range 20 {
		k := fmt.Sprint("k", i)
		nos[1].por(t, k, "travada")
		nos[0].falhar(t, nos[1:], "apagar", k)
	}
	nos = g.ligar(2, 1, 2)
	travarBalde(t, nos, RegraTrava{})
	for i := range 20 {
		nos[0].travar(t, fmt.Sprint("k", i), vidNulo, guarda("ON"))
	}
	assentar(t, nos)
	nos = g.ligar(3, 0, 1, 2, 3, 4)
	for _, n := range nos { // o reparo leva os baldes e as travas primeiro, e parou aí
		for _, b := range []string{bBaldes, bTravas} {
			l, _, err := nos[1].c.arm.listar(b, "", "", 100)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range l {
				if n != nos[0] {
					if err := n.c.arm.confirmar(m); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
	}
	for i := range 20 {
		espera(t, nos[i%5].exclui(fmt.Sprint("k", i), vidNulo, true), "AccessDenied")
	}
	assentar(t, nos)
	for i := range 20 {
		espera(t, nos[i%5].le(fmt.Sprint("k", i), vidNulo), "travada")
	}
}

// A mudança de servidores não termina sem a travada em todos os donos, e o que a
// trava recusou aparece no estado.
func TestTravadaRecusadaSeguraAMudanca(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 3)
	nos := g.ligar(2, 0, 1)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	nos[0].por(t, "k", "travada")
	travarBalde(t, nos, RegraTrava{})
	nos[0].travar(t, "k", vidNulo, guarda("ON"))
	assentar(t, nos)
	nos = g.ligar(3, 0, 1, 2)
	recusa := func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/i/confirmar" {
			return false
		}
		corpo, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(corpo))
		if !strings.Contains(string(corpo), "\"null\"") {
			return false
		}
		b := []byte(errTravada.Error())
		w.Header().Set("X-Paiol-Assinatura", nos[2].c.assinarResposta(r.Header.Get("X-Paiol-Assinatura"), 500, b))
		w.WriteHeader(500)
		w.Write(b)
		return true
	}
	nos[2].filtro.Store(&recusa)
	for range 3 {
		for _, n := range nos[:2] {
			if _, ok := n.c.reparar(ctx); ok || n.c.estadoLocal().Presas == 0 {
				t.Fatalf("completo %v, recusados %d", ok, n.c.estadoLocal().Presas)
			}
		}
	}
	nos[2].filtro.Store(nil)
	assentar(t, nos)
	if q := nos[0].c.estadoLocal().Presas; q != 0 {
		t.Error("recusados:", q)
	}
}

// Das outras "null", a mais velha que a travada já foi trocada por ela e não volta;
// a mais nova fica, com id próprio, e a travada entra no lugar dela.
func TestOrdemDasNulls(t *testing.T) {
	a := subirTeste(t, 1, 1)[0].c.arm
	nova := func() *Meta {
		m := &Meta{B: "bal", K: "k", V: proximaVersao(nil), Tam: 1, Blob: hexAleatorio(16)}
		m.numerar(versSuspenso)
		var err error
		if m.Sha, _, err = a.gravarBlob(m.Blob, bytes.NewReader(make([]byte, tamCifrado(1))), ""); err != nil {
			t.Fatal(err)
		}
		return m
	}
	velha, travada, sobra := nova(), nova(), nova()
	reg := &Meta{B: bTravas, K: travada.comoVersao().K, V: proximaVersao(nil)}
	if err := reg.porTrava(Trava{Guarda: "ON", Seq: travada.Seq}); err != nil {
		t.Fatal(err)
	}
	for _, x := range []*Meta{sobra, reg, travada.comoVersao()} {
		if err := a.confirmar(x); err != nil {
			t.Fatal(err)
		}
	}
	for _, x := range []*Meta{velha, velha.comoVersao()} {
		if err := a.confirmar(x); !errors.Is(err, errVersaoApagada) {
			t.Error("a mais velha:", err)
		}
	}
	for _, x := range []*Meta{sobra, sobra.comoVersao()} {
		if err := a.confirmar(x); !errors.Is(err, errTravada) {
			t.Error("a mais nova:", err)
		}
	}
	p := sobra.propria()
	antiga := *sobra // de antes do versionamento, chega de novo
	antiga.Vid, antiga.Seq = "", 0
	if err := a.confirmar(&antiga); !errors.Is(err, errTravada) {
		t.Error(err)
	}
	if d, err := a.donoDoBlob(sobra.Blob); err != nil || d == nil || d.K != p.K {
		t.Errorf("dono do conteúdo: %+v %v", d, err)
	}
	for id, seq := range map[[2]string]int64{{bVersoes, reg.K}: travada.Seq, {bVersoes, p.K}: sobra.Seq, {"bal", "k"}: sobra.Seq} {
		if m, err := a.meta(id[0], id[1]); err != nil || !m.vivo() || m.seq() != seq {
			t.Errorf("%q: %+v %v", id, m, err)
		}
	}
	if vig, _ := a.meta("bal", "k"); vig.Vid != p.Vid || !reVid.MatchString(p.Vid) {
		t.Error("vigente:", vig.Vid, p.Vid)
	}
}

// Versão com id: a exclusão que falhou antes da trava está em todos os donos novos.
func TestSobraNaoTiraVersaoTravada(t *testing.T) {
	ctx := context.Background()
	g := novoGrupo(t, 4)
	nos := g.ligar(3, 0, 1, 2, 3)
	if err := nos[0].criarBaldeNome(ctx, "bal"); err != nil {
		t.Fatal(err)
	}
	versionar(t, nos, versAtivo)
	assentar(t, nos)
	vs := map[string]string{}
	for i := range 24 {
		k := fmt.Sprint("k", i)
		vs[k] = nos[2].por(t, k, "travada")
		m, err := nos[2].c.registro(ctx, bVersoes, chaveVersao("bal", k, vs[k]))
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range nos[:2] {
			if err := n.c.arm.confirmar(lapide(m)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := nos[2].c.arm.meta(bVersoes, m.K); err != nil {
			t.Fatal(err)
		}
	}
	nos = g.ligar(2, 2, 3)
	travarBalde(t, nos, RegraTrava{})
	assentar(t, nos)
	for k, v := range vs {
		nos[0].travar(t, k, v, reterAte(modoConf, daqui(48*time.Hour), false))
	}
	nos = g.ligar(2, 0, 1, 2, 3)
	assentar(t, nos)
	for k, v := range vs {
		intacta(t, nos, k, v, "travada")
	}
}

// A exclusão autorizada, que já tirou uma versão, continua valendo para quem ainda
// tem a trava dela, e não vale para outro conteúdo da "null".
func TestExclusaoAutorizadaSoDaPropria(t *testing.T) {
	a := subirTeste(t, 1, 1)[0].c.arm
	for i, propria := range []bool{true, false} {
		k := fmt.Sprint("k", i)
		m := (&Meta{B: "bal", K: k, V: proximaVersao(nil)}).comoVersao()
		reg := &Meta{B: bTravas, K: m.K, V: proximaVersao(nil)}
		if err := reg.porTrava(Trava{Guarda: "ON", Seq: m.Seq}); err != nil {
			t.Fatal(err)
		}
		morta := lapide(m)
		if !propria {
			morta.Seq++
		}
		if err := morta.porTrava(Trava{Apagada: true}); err != nil {
			t.Fatal(err)
		}
		for _, x := range []*Meta{m, reg} {
			if err := a.confirmar(x); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.confirmar(morta); (err == nil) != propria {
			t.Error(propria, err)
		}
		if x, err := a.meta(bVersoes, m.K); err != nil || x.vivo() == propria {
			t.Error(propria, x, err)
		}
	}
}
