package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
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
	}{
		{nome: "um retirado", n: 3, sobras: 1, menos: []int{1, 2}, copias: 3},
		{nome: "um retirado, com 2 cópias", n: 3, sobras: 1, menos: []int{1, 2}, copias: 2},
		{nome: "dois retirados", n: 4, sobras: 2, menos: []int{2, 3}, copias: 2, semTravada: true},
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
							if sobra == "gravar" {
								continue // as duas ficam guardadas, e a leitura pode mostrar a outra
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

// A sobra de uma gravação pode ter ficado só como versão. Os donos da travada não a
// aceitam como vigente, e insistir nela não pode segurar a mudança de servidores.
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
				if noDisco(t, nos, k, vidNulo, seqs[k]) == 0 {
					t.Errorf("%s: a versão travada sumiu", k)
				}
				v := nos[0].por(t, k, "nova")
				cod := nos[0].exclui(k, v, false)
				if len(com) > 1 {
					continue // a maioria tem a sobra: a travada fica guardada, e não volta a vigente
				}
				// Uma versão que sai devolve o lugar à travada, não à sobra.
				espera(t, cod, "")
				if m, err := nos[0].c.registro(ctx, "bal", k); err != nil || m.seq() != seqs[k] {
					t.Errorf("%s: vigente %+v %v", k, m, err)
				}
			}
			assentar(t, nos)
		})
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
