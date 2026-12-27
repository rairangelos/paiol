package main

import (
	"bytes"
	"context"
	"encoding/json"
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

	bolt "go.etcd.io/bbolt"
)

func travarBalde(t *testing.T, nos []*noTeste, g RegraTrava) {
	t.Helper()
	if err := nos[0].mudarBalde(context.Background(), "bal", func(b *Balde) { b.Versoes, b.Trava = versAtivo, &g }, nil, 0); err != nil {
		t.Fatal(err)
	}
	for _, n := range nos {
		n.baldes.tirar("bal")
	}
}

func daqui(d time.Duration) int64 { return time.Now().Add(d).UnixMilli() }

func reterAte(modo string, ate int64, fura bool) func(*Trava, time.Time) error {
	return func(t *Trava, hora time.Time) error { return t.reter(modo, ate, hora, fura) }
}

func guarda(st string) func(*Trava, time.Time) error {
	return func(t *Trava, _ time.Time) error { t.Guarda = st; return nil }
}

func (n *noTeste) travar(t *testing.T, k, vid string, f func(*Trava, time.Time) error) {
	t.Helper()
	if err := n.c.mudarTrava(context.Background(), "bal", k, vid, f); err != nil {
		t.Fatal("travar", k, vid, err)
	}
}

func (n *noTeste) travaDe(t *testing.T, k, vid string) Trava {
	t.Helper()
	m, err := n.lerObjeto(context.Background(), "bal", k, vid)
	if err != nil {
		t.Fatal(k, vid, err)
	}
	x, err := n.c.travaDe(context.Background(), m)
	if err != nil {
		t.Fatal(k, vid, err)
	}
	return x
}

func (n *noTeste) exclui(k, vid string, fura bool) string {
	_, err := n.apagarObjeto(context.Background(), "bal", k, vid, fura)
	return codigo(err)
}

// intacta confere que a versão travada está legível em todos os servidores,
// antes e depois do reparo, e continua sem poder ser apagada.
func intacta(t *testing.T, nos []*noTeste, k, vid, texto string) {
	t.Helper()
	repararTodos(t, nos)
	for _, n := range nos {
		espera(t, n.le(k, vid), texto)
		espera(t, n.exclui(k, vid, true), "AccessDenied")
	}
	concorda(t, nos, k)
	integro(t, nos)
}

func TestRegrasDaTrava(t *testing.T) {
	hora := time.Now()
	p, f, ff := hora.Add(-time.Hour).UnixMilli(), hora.Add(time.Hour).UnixMilli(), hora.Add(2*time.Hour).UnixMilli()
	for _, c := range []struct {
		nome         string
		t            Trava
		apaga, bypas bool
	}{
		{"sem trava", Trava{}, true, true},
		{"governance", Trava{Modo: modoGov, Ate: f}, false, true},
		{"compliance", Trava{Modo: modoConf, Ate: f}, false, false},
		{"modo desconhecido", Trava{Modo: "OUTRO", Ate: f}, false, false},
		{"vencidas", Trava{Modo: modoConf, Ate: p}, true, true},
		{"vence agora", Trava{Modo: modoGov, Ate: hora.UnixMilli()}, true, true},
		{"guarda", Trava{Guarda: "ON"}, false, false},
		{"guarda com retenção vencida", Trava{Modo: modoGov, Ate: p, Guarda: "ON"}, false, false},
		{"guarda tirada", Trava{Guarda: "OFF"}, true, true},
		{"guarda tirada, retida", Trava{Guarda: "OFF", Modo: modoConf, Ate: f}, false, false},
	} {
		if (c.t.impede(hora, false) == nil) != c.apaga || (c.t.impede(hora, true) == nil) != c.bypas {
			t.Error("apagar:", c.nome)
		}
	}
	for _, c := range []struct {
		nome      string
		modo      string
		ate       int64
		para      string
		novo      int64
		ok, bypas bool
	}{
		{"primeira", "", 0, modoConf, f, true, true},
		{"estender governance", modoGov, f, modoGov, ff, true, true},
		{"mesma data", modoConf, f, modoConf, f, true, true},
		{"encurtar governance", modoGov, ff, modoGov, f, false, true},
		{"tirar governance", modoGov, f, "", 0, false, true},
		{"governance vira compliance", modoGov, f, modoConf, ff, false, true},
		{"estender compliance", modoConf, f, modoConf, ff, true, true},
		{"encurtar compliance", modoConf, ff, modoConf, f, false, false},
		{"tirar compliance", modoConf, f, "", 0, false, false},
		{"compliance vira governance", modoConf, f, modoGov, ff, false, false},
		{"vencida muda à vontade", modoConf, p, modoGov, f, true, true},
		{"tirar vencida", modoConf, p, "", 0, true, true},
	} {
		for _, fura := range []bool{false, true} {
			x := Trava{Modo: c.modo, Ate: c.ate, Guarda: "ON"}
			quer := c.ok
			if fura {
				quer = c.bypas
			}
			err := x.reter(c.para, c.novo, hora, fura)
			if (err == nil) != quer || x.Guarda != "ON" || err == nil && (x.Modo != c.para || x.Ate != c.novo) || err != nil && (x.Modo != c.modo || x.Ate != c.ate) {
				t.Errorf("%s, fura=%v: %v %+v", c.nome, fura, err, x)
			}
		}
	}
	// Trava que este servidor não entende por inteiro é erro, não ausência.
	for _, d := range []string{`{"modo":"COMPLIANCE","ate":1,"futuro":1}`, `[]`, `{"ate":"x"}`} {
		if _, err := travaDaVersao(nil, &Meta{Dados: json.RawMessage(d)}); err == nil {
			t.Error("aceitou", d)
		}
	}
}

func TestLerRegraTrava(t *testing.T) {
	x := func(dentro string) string {
		return `<ObjectLockConfiguration xmlns="` + xmlnsS3 + `"><ObjectLockEnabled>Enabled</ObjectLockEnabled>` + dentro + `</ObjectLockConfiguration>`
	}
	r := func(d string) string { return x("<Rule><DefaultRetention>" + d + "</DefaultRetention></Rule>") }
	for _, c := range []struct {
		x, cod string
		quer   RegraTrava
	}{
		{x(""), "", RegraTrava{}},
		{r("<Mode>GOVERNANCE</Mode><Days>30</Days>"), "", RegraTrava{Modo: modoGov, Dias: 30}},
		{r("<Mode>COMPLIANCE</Mode><Years>100</Years>"), "", RegraTrava{Modo: modoConf, Anos: 100}},
		{r("<Mode>COMPLIANCE</Mode><Days>1</Days><Years>1</Years>"), "MalformedXML", RegraTrava{}},
		{r("<Mode>COMPLIANCE</Mode>"), "MalformedXML", RegraTrava{}},
		{r("<Mode>governance</Mode><Days>1</Days>"), "MalformedXML", RegraTrava{}},
		{r("<Days>1</Days>"), "MalformedXML", RegraTrava{}},
		{r("<Mode>GOVERNANCE</Mode><Days>um</Days>"), "MalformedXML", RegraTrava{}},
		{r("<Mode>GOVERNANCE</Mode><Days>1</Days><Outro/>"), "MalformedXML", RegraTrava{}},
		{r("<Mode>GOVERNANCE</Mode><Days>0</Days>"), "InvalidRetentionPeriod", RegraTrava{}},
		{r("<Mode>GOVERNANCE</Mode><Days>-1</Days>"), "InvalidRetentionPeriod", RegraTrava{}},
		{r("<Mode>GOVERNANCE</Mode><Years>101</Years>"), "InvalidRetentionPeriod", RegraTrava{}},
		{x("<Rule/>"), "MalformedXML", RegraTrava{}},
		{x("<Rule/><Rule/>"), "MalformedXML", RegraTrava{}},
		{`<ObjectLockConfiguration><ObjectLockEnabled>Disabled</ObjectLockEnabled></ObjectLockConfiguration>`, "MalformedXML", RegraTrava{}},
		{`<ObjectLockConfiguration/>`, "MalformedXML", RegraTrava{}},
		{"", "MalformedXML", RegraTrava{}},
	} {
		g, err := lerRegraTrava([]byte(c.x))
		if codigo(err) != c.cod || err == nil && *g != c.quer {
			t.Errorf("%s: %+v %v", c.x, g, err)
		}
	}
}

func TestTravaDoPedido(t *testing.T) {
	const M, D, G = "X-Amz-Object-Lock-Mode", "X-Amz-Object-Lock-Retain-Until-Date", "X-Amz-Object-Lock-Legal-Hold"
	const F = "2099-01-02T03:04:05Z"
	ate := time.Date(2099, 1, 2, 3, 4, 5, 0, time.UTC).UnixMilli()
	for _, c := range []struct {
		r    *http.Request
		cod  string
		quer Trava
	}{
		{pedidoEtiq(""), "", Trava{}},
		{pedidoEtiq("", M, modoGov, D, F), "", Trava{Modo: modoGov, Ate: ate}},
		{pedidoEtiq("", M, modoConf, D, "2099-01-02T00:04:05.000-03:00", G, "ON"), "", Trava{Modo: modoConf, Ate: ate, Guarda: "ON"}},
		{pedidoEtiq("", G, "OFF"), "", Trava{Guarda: "OFF"}},
		{pedidoEtiq("?x-amz-object-lock-mode=GOVERNANCE&X-Amz-Object-Lock-Retain-Until-Date=" + F), "", Trava{Modo: modoGov, Ate: ate}},
		{pedidoEtiq("?x-amz-object-lock-legal-hold=OFF", G, "ON"), "InvalidArgument", Trava{}},
		{pedidoEtiq("", M, modoGov), "InvalidArgument", Trava{}},
		{pedidoEtiq("", D, F), "InvalidArgument", Trava{}},
		{pedidoEtiq("", M, "X", D, F), "InvalidArgument", Trava{}},
		{pedidoEtiq("", M, modoGov, D, "2001-01-01T00:00:00Z"), "InvalidArgument", Trava{}},
		{pedidoEtiq("", M, modoGov, D, "amanhã"), "InvalidArgument", Trava{}},
		{pedidoEtiq("", G, "on"), "InvalidArgument", Trava{}},
		{pedidoEtiq("", G, ""), "InvalidArgument", Trava{}},
		{pedidoEtiq("?x-amz-object-lock-mode="), "InvalidArgument", Trava{}},
		{pedidoEtiq("", "X-Amz-Object-Lock-Modo", modoGov), "NotImplemented", Trava{}},
		{pedidoEtiq("?X-Amz-Object-Lock-Retain-Until=" + F), "NotImplemented", Trava{}},
		{pedidoEtiq("", M, modoGov, D, "9999-12-31T23:59:59-23:59"), "InvalidArgument", Trava{}},
		{pedidoEtiq("", M, modoGov, D, time.Now().AddDate(100, 0, 1).UTC().Format(time.RFC3339)), "InvalidArgument", Trava{}},
	} {
		m := &Meta{}
		err := lerCabecalhos(c.r, m)
		x, e := travaDaVersao(nil, m)
		if codigo(err) != c.cod || e != nil || err == nil && x != c.quer {
			t.Errorf("%v %v: %+v %v %v", c.r.URL, c.r.Header, x, err, e)
		}
	}
}

func TestTravaImpedeExclusao(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		a, z := nos[0], nos[len(nos)-1]
		a.por(t, "k", "antigo")
		travarBalde(t, nos, RegraTrava{})
		v1, v2, v3 := a.por(t, "k", "um"), a.por(t, "k", "dois"), a.por(t, "k", "tres")
		a.travar(t, "k", "", reterAte(modoConf, daqui(time.Hour), false)) // sem versão: a vigente
		if x := z.travaDe(t, "k", v3); x.Modo != modoConf {
			t.Fatalf("%+v", x)
		}
		a.travar(t, "k", v2, reterAte(modoGov, daqui(time.Hour), false))
		z.travar(t, "k", v1, guarda("ON"))
		z.travar(t, "k", vidNulo, guarda("ON")) // objeto de antes do versionamento
		for i, n := range nos {
			for _, v := range []string{v1, v2, v3, vidNulo} {
				espera(t, n.exclui("k", v, false), "AccessDenied")
				if v != v2 {
					espera(t, n.exclui("k", v, true), "AccessDenied")
				}
				m, err := n.lerObjeto(context.Background(), "bal", "k", v)
				if err != nil {
					t.Fatal(i, err)
				}
				if err := n.c.podeApagar(context.Background(), m); !errors.Is(err, eTravado) {
					t.Fatal(i, v, err)
				}
			}
		}
		espera(t, a.le("k", ""), "tres")
		// A exclusão comum continua: só esconde.
		mk := z.apagar(t, "k", "")
		if !mk.Marca {
			t.Fatal(mk)
		}
		if err := a.removerBalde(context.Background(), "bal"); !errors.Is(err, eBaldeCheio) {
			t.Fatal("removeu balde com versões travadas", err)
		}
		espera(t, codigo(a.c.podeApagar(context.Background(), mk)), "")
		a.apagar(t, "k", mk.Vid) // marcador não tem trava
		// Etiquetar, e voltar a versão anterior, não mexem na trava.
		z.poe(t, "k", v3, "e", "1")
		espera(t, z.exclui("k", v3, true), "AccessDenied")
		espera(t, z.exclui("k", v2, true), "") // administrador passando por cima
		a.travar(t, "k", v1, guarda("OFF"))
		espera(t, z.exclui("k", v1, false), "")
		espera(t, a.le("k", v1), "NoSuchVersion")
		espera(t, codigo(a.c.mudarTrava(context.Background(), "bal", "k", v1, guarda("ON"))), "NoSuchKey")
		intacta(t, nos, "k", v3, "tres")
		intacta(t, nos, "k", vidNulo, "antigo")
		a.travar(t, "k", vidNulo, guarda("OFF"))
		espera(t, z.exclui("k", vidNulo, false), "")
		repararTodos(t, nos)
		espera(t, a.le("k", vidNulo), "NoSuchVersion")
		espera(t, a.le("k", ""), "tres")
		integro(t, nos)
		// Das versões apagadas não sobra registro de trava.
		n := 0
		if err := a.c.listar(context.Background(), bTravas, "bal\x00", "", func(*Meta) (string, bool) { n++; return "", false }); err != nil || n != 1 {
			t.Fatal("registros de trava:", n, err)
		}
	})
}

func TestTravaVenceSozinha(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		travarBalde(t, nos, RegraTrava{})
		a := nos[0]
		v := a.por(t, "k", "um")
		a.travar(t, "k", v, reterAte(modoConf, daqui(1500*time.Millisecond), false))
		espera(t, a.exclui("k", v, true), "AccessDenied")
		time.Sleep(1700 * time.Millisecond)
		m, _ := a.lerObjeto(context.Background(), "bal", "k", v)
		if err := a.c.podeApagar(context.Background(), m); err != nil {
			t.Fatal(err)
		}
		espera(t, a.exclui("k", v, false), "")
		espera(t, a.le("k", v), "NoSuchVersion")
	})
}

func TestTravaPadraoDoBalde(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		ctx := context.Background()
		a, z := nos[0], nos[len(nos)-1]
		versionar(t, nos, versAtivo)
		v0 := a.por(t, "k", "antes")
		travarBalde(t, nos, RegraTrava{Modo: modoConf, Dias: 30})
		v1 := a.por(t, "k", "um")
		espera(t, a.travaDe(t, "k", v0).Modo, "") // só vale para gravações novas
		m, _ := z.lerObjeto(ctx, "bal", "k", v1)
		if x := z.travaDe(t, "k", v1); x.Modo != modoConf || x.Ate != m.Mod+30*24*3600*1000 {
			t.Fatalf("%+v %d", x, m.Mod)
		}
		espera(t, z.exclui("k", v1, true), "AccessDenied")
		// A pedida vale no lugar da padrão; só a guarda legal se soma a ela.
		for _, c := range []struct{ pede, quer Trava }{
			{Trava{Modo: modoGov, Ate: 9e12}, Trava{Modo: modoGov, Ate: 9e12}},
			{Trava{Guarda: "ON"}, Trava{Modo: modoConf, Guarda: "ON"}},
		} {
			m := &Meta{B: "bal", K: "p"}
			if err := errors.Join(m.porTrava(c.pede), a.c.gravar(ctx, m, strings.NewReader("x"), 1, nil)); err != nil {
				t.Fatal(err)
			}
			x := z.travaDe(t, "p", m.Vid)
			if c.quer.Ate == 0 {
				c.quer.Ate = m.Mod + 30*24*3600*1000
			}
			if x != c.quer {
				t.Fatalf("%+v, esperava %+v", x, c.quer)
			}
		}
		if mk := a.apagar(t, "k", ""); !mk.Marca || len(mk.Dados) > 0 {
			t.Fatal("marcador com trava", mk)
		}
		espera(t, z.exclui("k", v0, false), "")
		repararTodos(t, nos)
		espera(t, z.le("k", v1), "um")
		integro(t, nos)
	})
}

// O objeto nunca aparece sem a trava com que foi enviado: ela está no mesmo registro.
func TestTravaNasceComOObjeto(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{Modo: modoGov, Dias: 1})
	var visto, solto atomic.Int64
	for i := range nos {
		f := func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/i/confirmar" { // antes e depois de cada servidor gravar
				nos[i].c.manipuladorInterno().ServeHTTP(w, r)
				for _, n := range nos {
					if m, _ := n.c.arm.meta("bal", "k"); m.vivo() {
						visto.Add(1)
						if len(m.Dados) == 0 {
							solto.Add(1)
						}
					}
				}
				return true
			}
			return false
		}
		nos[i].filtro.Store(&f)
	}
	nos[0].por(t, "k", "um")
	if visto.Load() == 0 || solto.Load() != 0 {
		t.Fatal(visto.Load(), solto.Load())
	}
	// Trava pedida em balde que não a tem: nada é gravado.
	if err := nos[0].criarBaldeNome(ctx, "outro"); err != nil {
		t.Fatal(err)
	}
	m := &Meta{B: "outro", K: "k"}
	if err := m.porTrava(Trava{Guarda: "ON"}); err != nil {
		t.Fatal(err)
	}
	espera(t, codigo(nos[1].c.gravar(ctx, m, strings.NewReader("x"), 1, nil)), "InvalidRequest")
	if x, err := nos[0].c.registro(ctx, "outro", "k"); x != nil || err != nil {
		t.Fatal(x, err)
	}
}

// ---------- corridas ----------

// Quem etiqueta já leu a versão quando a trava é confirmada, e termina depois.
func TestEtiquetaNaoDerrubaTrava(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{})
	for i := range 40 {
		k := fmt.Sprint("k", i)
		v := nos[0].por(t, k, "um")
		ate := daqui(time.Hour)
		var uma sync.Once
		if _, err := nos[1].c.ajustar(ctx, "bal", k, "", func(m *Meta) error {
			uma.Do(func() {
				nos[0].travar(t, k, "", reterAte(modoConf, ate, false))
				nos[0].travar(t, k, "", guarda("ON"))
			})
			m.Etiq = map[string]string{"e": "1"}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for _, n := range nos {
			if x := n.travaDe(t, k, v); x.Modo != modoConf || x.Ate != ate || x.Guarda != "ON" {
				t.Fatalf("%s: %+v", k, x)
			}
			n.ve(t, k, v, "e", "1")
		}
		espera(t, nos[1].exclui(k, v, true), "AccessDenied")
	}
}

// Retenção e guarda legal ao mesmo tempo: as duas ficam. E estender vence
// quem leu a data antiga e pediu uma menor que a nova.
func TestTravasSimultaneas(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{})
	t1, t2, t3 := daqui(time.Hour), daqui(2*time.Hour), daqui(3*time.Hour)
	for _, modo := range []string{modoGov, modoConf} {
		v := nos[0].por(t, modo, "um")
		nos[0].travar(t, modo, v, reterAte(modo, t1, false))
		var uma sync.Once
		err := nos[1].c.mudarTrava(ctx, "bal", modo, v, func(x *Trava, hora time.Time) error {
			e := x.reter(modo, t2, hora, false) // vista daqui, é uma extensão
			uma.Do(func() {
				nos[2].travar(t, modo, v, reterAte(modo, t3, false))
				nos[2].travar(t, modo, v, guarda("ON"))
			})
			return e
		})
		espera(t, codigo(err), "AccessDenied")
		if x := nos[0].travaDe(t, modo, v); x.Ate != t3 || x.Guarda != "ON" || x.Modo != modo {
			t.Fatalf("%+v", x)
		}
	}
}

// A trava é confirmada depois de a exclusão ter lido e conferido a versão.
func TestTravaDuranteExclusao(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{})
	for _, vigente := range []bool{true, false} {
		k := fmt.Sprint(vigente)
		nos[0].por(t, k, "zero")
		v := nos[0].por(t, k, "um")
		if !vigente {
			nos[0].por(t, k, "dois")
		}
		antes := nos[2].le(k, "")
		_, err := nos[1].c.excluirVersaoFurando(ctx, "bal", k, v, true, func(*Meta) error {
			nos[0].travar(t, k, v, reterAte(modoConf, daqui(time.Hour), false))
			return nil
		})
		espera(t, codigo(err), "AccessDenied")
		espera(t, nos[2].le(k, ""), antes)
		intacta(t, nos, k, v, "um")
	}
}

// A trava é confirmada com a exclusão já disputando o registro: depois de tudo o
// que ela leu, e antes de a marca dela ser aceita.
func TestTravaNoMeioDaDisputa(t *testing.T) {
	ctx := context.Background()
	for _, rota := range []string{"/i/prometer", "/i/aceitar"} {
		nos := subirTeste(t, 3, 3)
		travarBalde(t, nos, RegraTrava{})
		nos[0].por(t, "k", "zero")
		v := nos[0].por(t, "k", "um")
		var ja atomic.Bool
		var travou error
		f := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == rota && ja.CompareAndSwap(false, true) {
				travou = nos[0].c.mudarTrava(ctx, "bal", "k", v, reterAte(modoConf, daqui(time.Hour), false))
			}
			return false
		}
		nos[2].filtro.Store(&f)
		nos[0].filtro.Store(&f)
		_, err := nos[1].c.excluirVersaoFurando(ctx, "bal", "k", v, true, nil)
		if !ja.Load() {
			t.Fatal("a trava do meio não rodou")
		}
		nos[0].filtro.Store(nil)
		nos[2].filtro.Store(nil)
		if (travou == nil) == (err == nil) {
			t.Fatalf("%s: só uma das duas pode ser confirmada: trava %v, exclusão %v", rota, travou, err)
		}
		if travou == nil {
			intacta(t, nos, "k", v, "um")
			continue
		}
		repararTodos(t, nos)
		espera(t, nos[2].le("k", v), "NoSuchVersion")
		integro(t, nos)
	}
}

// A versão é apagada depois de a trava a ter lido: a trava não é confirmada.
func TestExclusaoDuranteTrava(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{})
	nos[0].por(t, "k", "um")
	v := nos[0].por(t, "k", "dois")
	var uma sync.Once
	err := nos[1].c.mudarTrava(ctx, "bal", "k", v, func(x *Trava, hora time.Time) error {
		uma.Do(func() { nos[0].apagar(t, "k", v) })
		return x.reter(modoConf, daqui(time.Hour), hora, false)
	})
	if !errors.Is(err, errNaoExiste) {
		t.Fatal(err)
	}
	repararTodos(t, nos)
	for _, n := range nos {
		espera(t, n.le("k", v), "NoSuchVersion")
		espera(t, n.le("k", ""), "um")
	}
	if r, err := nos[0].c.registro(ctx, bTravas, chaveVersao("bal", "k", v)); err != nil || r.vivo() {
		t.Fatal("sobrou trava de versão que não existe", r, err)
	}
	integro(t, nos)
}

// O servidor cai entre marcar a exclusão e apagar.
func TestQuedaDepoisDeMarcarExclusao(t *testing.T) {
	ctx := context.Background()
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		travarBalde(t, nos, RegraTrava{})
		a, z := nos[0], nos[len(nos)-1]
		v := a.por(t, "k", "um")
		m, _ := a.lerObjeto(ctx, "bal", "k", v)
		if usou, err := a.c.autorizarExclusao(ctx, m, false); err != nil || !usou {
			t.Fatal(usou, err)
		}
		repararTodos(t, nos)
		espera(t, z.le("k", ""), "um") // nada se perdeu
		espera(t, codigo(z.c.mudarTrava(ctx, "bal", "k", v, guarda("ON"))), "OperationAborted")
		espera(t, z.exclui("k", v, false), "") // pedir de novo termina
		espera(t, a.le("k", v), "NoSuchVersion")
		repararTodos(t, nos)
		integro(t, nos)
	})
}

// Um servidor que ainda não sabe que a trava foi ligada decide apagar, e a trava
// é confirmada em outro antes de ele terminar.
func TestExclusaoComCacheVelho(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{})
	for _, caso := range []string{"todos", "um sem a trava"} {
		k := caso
		nos[0].por(t, k, "zero")
		v := nos[0].por(t, k, "um")
		b := nos[1]
		certa := b.c.regraTrava
		b.c.regraTrava = func(context.Context, string) (*RegraTrava, error) {
			if caso != "todos" {
				nos[2].fora.Store(true) // não recebe a trava, mas receberá a exclusão
			}
			nos[0].travar(t, k, v, reterAte(modoConf, daqui(time.Hour), false))
			nos[2].fora.Store(false)
			return nil, nil
		}
		_, err := b.c.excluirVersaoFurando(ctx, "bal", k, v, true, nil)
		b.c.regraTrava = certa
		if err == nil {
			t.Fatal(caso, "apagou versão travada")
		}
		intacta(t, nos, k, v, "um")
	}
}

// Um servidor desatualizado manda apagar sem conferir nada, e ele mesmo aceita.
func TestExclusaoDeServidorAntigo(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{})
	for _, junto := range []bool{true, false} { // trava pedida no envio, ou depois
		k := fmt.Sprint(junto)
		m := &Meta{B: "bal", K: k}
		if junto {
			if err := m.porTrava(Trava{Modo: modoConf, Ate: daqui(time.Hour)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := nos[0].c.gravar(ctx, m, strings.NewReader("um"), 2, nil); err != nil {
			t.Fatal(err)
		}
		if !junto {
			nos[0].travar(t, k, m.Vid, guarda("ON"))
		}
		cop, _ := nos[0].c.registro(ctx, bVersoes, chaveVersao("bal", k, m.Vid))
		morta := &Meta{B: cop.B, K: cop.K, V: versaoTroca(cop.V), Vid: cop.Vid, Seq: cop.Seq, Del: true, Mod: time.Now().UnixMilli()}
		// O antigo não tem a conferência: grava direto no próprio índice.
		a := nos[2].c.arm
		var sobra string
		if err := a.db.Update(func(tx *bolt.Tx) error {
			if _, _, err := a.trocarRegistro(tx, morta); err != nil {
				return err
			}
			vig, err := lerIdx(tx, chaveIdx("bal", k))
			if err != nil {
				return err
			}
			if err := tx.Bucket(bktMeta).Delete(chaveIdx("bal", k)); err != nil {
				return err
			}
			sobra, err = acertarDono(tx, vig)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		a.apagarBlob(sobra)
		if err := nos[2].c.espalhar(ctx, morta, nos[2].c.donos("bal", k)); !errors.Is(err, errQuorum) {
			t.Fatal("a maioria aceitou", err)
		}
		intacta(t, nos, k, m.Vid, "um")
	}
}

// Servidor antigo não anuncia suporte: ligar é recusado.
func TestLigarTravaExigeTodos(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	const cfg = "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"
	for _, n := range nos {
		n.baldes.ttl = -time.Second // sem espera
	}
	ligar := func() string {
		r := httptest.NewRequest("PUT", "/bal?object-lock", strings.NewReader(cfg))
		r.Header.Set("X-Amz-Checksum-Crc32", somaDe("crc32", cfg))
		return codigo(nos[0].gravarTravaBalde(httptest.NewRecorder(), r, "bal", &ctxAssin{}))
	}
	f := estadoFalso(nos[2], func(e *Estado) { e.Trava = false })
	nos[2].filtro.Store(&f)
	espera(t, ligar(), "ServiceUnavailable")
	r := httptest.NewRequest("PUT", "/novo", nil)
	r.Header.Set("X-Amz-Bucket-Object-Lock-Enabled", "true")
	espera(t, codigo(nos[0].criarBalde(httptest.NewRecorder(), r, "novo", &ctxAssin{})), "ServiceUnavailable")
	nos[2].filtro.Store(nil)
	nos[2].fora.Store(true)
	espera(t, ligar(), "ServiceUnavailable")
	nos[2].fora.Store(false)
	versionar(t, nos, versSuspenso)
	espera(t, ligar(), "InvalidBucketState")
	versionar(t, nos, versAtivo)
	espera(t, ligar(), "")
	espera(t, codigo(nos[0].criarBalde(httptest.NewRecorder(), r, "novo", &ctxAssin{})), "")
	b, err := nos[1].lerBalde(context.Background(), "novo")
	if err != nil || b.Trava == nil || b.Versoes != versAtivo {
		t.Fatal(b, err)
	}
	// Ligada, o versionamento não é mais suspenso.
	r = httptest.NewRequest("PUT", "/bal?versioning", strings.NewReader("<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"))
	espera(t, codigo(nos[1].gravarVersionamento(httptest.NewRecorder(), r, "bal", &ctxAssin{})), "InvalidBucketState")
}

func somaDe(algo, s string) string {
	c, _ := novoCorpo(httptest.NewRequest("PUT", "/", strings.NewReader(s)), &ctxAssin{})
	c.algo, c.soma, c.somaEsp = algo, somas[algo](), "x"
	new(bytes.Buffer).ReadFrom(c)
	return c.SomaB64
}

// estadoFalso devolve um filtro que altera a resposta de /i/estado.
func estadoFalso(n *noTeste, f func(*Estado)) func(http.ResponseWriter, *http.Request) bool {
	return func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/i/estado" {
			return false
		}
		e := n.c.estadoLocal()
		f(&e)
		b, _ := json.Marshal(e)
		w.Header().Set("X-Paiol-Assinatura", n.c.assinarResposta(r.Header.Get("X-Paiol-Assinatura"), 200, b))
		w.Write(b)
		return true
	}
}

// Vale o relógio mais atrasado: o adiantado não vence a retenção antes da hora.
func TestTravaComRelogiosDiferentes(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{})
	a := nos[0]
	v := a.por(t, "k", "um")
	a.travar(t, "k", v, reterAte(modoConf, daqui(200*time.Millisecond), false))
	time.Sleep(300 * time.Millisecond)
	f := estadoFalso(nos[1], func(e *Estado) { e.Hora -= 60_000 })
	nos[1].filtro.Store(&f)
	a.c.relogio.tirar("")
	espera(t, a.exclui("k", v, false), "AccessDenied")
	espera(t, codigo(a.c.mudarTrava(context.Background(), "bal", "k", v, reterAte("", 0, true))), "AccessDenied")
	// Sem a maioria para conferir a hora, não apaga.
	a.c.relogio.tirar("")
	nos[1].fora.Store(true)
	nos[2].fora.Store(true)
	espera(t, a.exclui("k", v, false), "ServiceUnavailable")
	nos[1].fora.Store(false)
	nos[2].fora.Store(false)
	nos[1].filtro.Store(nil)
	a.c.relogio.tirar("")
	espera(t, a.exclui("k", v, false), "")
}

// ---------- versão "null" ----------

// A "null" travada não é trocada nem por quem se lembra do balde sem trava, com
// o versionamento suspenso ou nunca ligado.
func TestNullTravadaNaoETrocada(t *testing.T) {
	ctx := context.Background()
	for _, est := range []string{"", versSuspenso} {
		emAmbos(t, func(t *testing.T, nos []*noTeste) {
			a, b := nos[0], nos[len(nos)-1]
			a.por(t, "k", "antigo")
			a.por(t, "apaga", "antigo")
			travarBalde(t, nos, RegraTrava{})
			a.travar(t, "k", "", guarda("ON"))
			a.travar(t, "apaga", vidNulo, guarda("ON"))
			versiona, regra := b.c.versiona, b.c.regraTrava
			b.c.versiona = func(context.Context, string, bool) (string, error) { return est, nil }
			b.c.regraTrava = func(context.Context, string) (*RegraTrava, error) { return nil, nil }
			m := &Meta{B: "bal", K: "k"}
			if err := b.c.gravar(ctx, m, strings.NewReader("novo"), 4, nil); err == nil && m.Vid == vidNulo {
				t.Error("trocou a null travada")
			}
			b.apagarObjeto(ctx, "bal", "apaga", "", false)
			b.c.versiona, b.c.regraTrava = versiona, regra
			repararTodos(t, nos)
			for _, n := range nos {
				espera(t, n.le("k", vidNulo), "antigo")
				espera(t, n.le("apaga", vidNulo), "antigo")
				espera(t, n.exclui("k", vidNulo, true), "AccessDenied")
			}
			if ruins, _ := a.c.vistoriar(ctx); ruins > 0 {
				t.Fatal("danificados", ruins)
			}
		})
	}
}

// Um dono guarda uma "null" diferente, de uma gravação que não chegou à maioria.
// A trava não é confirmada enquanto eles não concordarem.
func TestTravarNullComDonoDiferente(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	nos[0].por(t, "k", "um")
	id := hexAleatorio(16)
	so := nos[2].c.arm
	sha, _, err := so.gravarBlob(id, bytes.NewReader(make([]byte, tamCifrado(1))), "")
	if err != nil {
		t.Fatal(err)
	}
	w := &Meta{B: "bal", K: "k", V: proximaVersao(nil), Blob: id, Tam: 1, Sha: sha, Mod: time.Now().UnixMilli()}
	if err := so.confirmar(w); err != nil {
		t.Fatal(err)
	}
	f := func(_ http.ResponseWriter, r *http.Request) bool { // a maioria responde antes dele
		if r.URL.Path == "/i/meta" {
			time.Sleep(100 * time.Millisecond)
		}
		return false
	}
	nos[2].filtro.Store(&f)
	travarBalde(t, nos, RegraTrava{})
	err = nos[0].c.mudarTrava(ctx, "bal", "k", vidNulo, reterAte(modoConf, daqui(time.Hour), false))
	nos[2].filtro.Store(nil)
	espera(t, codigo(err), "ServiceUnavailable")
	if r, err := nos[0].c.registro(ctx, bTravas, chaveVersao("bal", "k", vidNulo)); err != nil || r.vivo() {
		t.Fatal("sobrou trava não confirmada", r, err)
	}
	repararTodos(t, nos)
	nos[0].travar(t, "k", vidNulo, reterAte(modoConf, daqui(time.Hour), false))
	repararTodos(t, nos)
	for _, n := range nos {
		espera(t, n.exclui("k", vidNulo, true), "AccessDenied")
		if m, err := n.c.arm.meta(bVersoes, chaveVersao("bal", "k", vidNulo)); err != nil || m.Blob != id {
			t.Fatal(m, err)
		}
	}
}

// Com um servidor fora: versões novas travam normalmente, e quem volta aprende.
func TestTravaComServidorFora(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	nos[0].por(t, "velho", "x")
	travarBalde(t, nos, RegraTrava{})
	v := nos[0].por(t, "k", "um")
	nos[2].fora.Store(true)
	nos[0].travar(t, "k", v, reterAte(modoConf, daqui(time.Hour), false))
	espera(t, nos[1].exclui("k", v, true), "AccessDenied")
	espera(t, codigo(nos[0].c.mudarTrava(context.Background(), "bal", "velho", vidNulo, guarda("ON"))), "ServiceUnavailable")
	nos[1].fora.Store(true)
	espera(t, codigo(nos[0].c.mudarTrava(context.Background(), "bal", "k", v, guarda("ON"))), "ServiceUnavailable")
	espera(t, nos[0].exclui("k", v, true), "ServiceUnavailable")
	nos[1].fora.Store(false)
	nos[2].fora.Store(false)
	intacta(t, nos, "k", v, "um")
	nos[0].fora.Store(true) // decide quem estava fora
	espera(t, nos[2].exclui("k", v, true), "AccessDenied")
}

// O balde some do índice e é recriado sem trava: as versões travadas que
// sobrarem continuam protegidas.
func TestBaldeRecriadoSemTrava(t *testing.T) {
	ctx := context.Background()
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		travarBalde(t, nos, RegraTrava{Modo: modoConf, Dias: 1})
		v1 := nos[0].por(t, "k", "um")
		travarBalde(t, nos, RegraTrava{})
		v2 := nos[0].por(t, "depois", "dois")
		nos[0].travar(t, "depois", v2, guarda("ON"))
		tirar := func(*Meta) (*Meta, error) { return &Meta{Del: true}, nil } // removerBalde sem conferir nada
		if err := errors.Join(nos[0].c.mudarRegistro(ctx, bBaldes, "bal", tirar), nos[0].criarBaldeNome(ctx, "bal")); err != nil {
			t.Fatal(err)
		}
		for _, n := range nos {
			n.baldes.tirar("bal")
		}
		for _, n := range nos {
			if n.exclui("k", v1, true) == "" || n.exclui("depois", v2, true) == "" {
				t.Fatal("apagou versão travada")
			}
		}
		nos[0].por(t, "k", "novo") // não a troca
		repararTodos(t, nos)
		for _, n := range nos {
			espera(t, n.le("k", v1), "um")
			espera(t, n.le("depois", v2), "dois")
		}
		integro(t, nos)
	})
}

// Quem nasceu travada sai com o bypass, e o reparo não a traz de volta.
func TestNascidaTravadaSai(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		travarBalde(t, nos, RegraTrava{Modo: modoGov, Dias: 1})
		v := nos[0].por(t, "k", "um")
		espera(t, nos[0].exclui("k", v, false), "AccessDenied")
		espera(t, nos[0].exclui("k", v, true), "")
		repararTodos(t, nos)
		espera(t, nos[0].le("k", v), "NoSuchVersion")
	})
}

// A trava chega com a exclusão já autorizada, antes de a lápide ser gravada.
func TestTravaAntesDaLapide(t *testing.T) {
	ctx := context.Background()
	for range 20 {
		nos := subirTeste(t, 3, 3)
		travarBalde(t, nos, RegraTrava{})
		v := nos[0].por(t, "k", "um")
		nos[0].por(t, "k", "dois")
		var uma sync.Once
		var travou error
		f := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/i/confirmar" {
				uma.Do(func() {
					travou = nos[2].c.mudarTrava(ctx, "bal", "k", v, reterAte(modoConf, daqui(time.Hour), false))
				})
			}
			return false
		}
		nos[0].filtro.Store(&f)
		nos[2].filtro.Store(&f)
		_, err := nos[1].c.excluirVersaoFurando(ctx, "bal", "k", v, true, nil)
		nos[0].filtro.Store(nil)
		nos[2].filtro.Store(nil)
		repararTodos(t, nos)
		if travou == nil && (err == nil || nos[0].le("k", v) != "um") {
			t.Fatal("trava confirmada, e a exclusão também:", err, nos[0].le("k", v))
		}
	}
}

// A conferência depois da trava falha. O que já estava confirmado fica, seja de
// antes (junto=false), seja de outro pedido que chegou no meio (junto=true).
func TestConferenciaFalhaNaoDesfazOutra(t *testing.T) {
	ctx := context.Background()
	for _, junto := range []bool{false, true} {
		nos := subirTeste(t, 3, 3)
		travarBalde(t, nos, RegraTrava{})
		v := nos[0].por(t, "k", "um")
		if !junto {
			nos[0].travar(t, "k", v, reterAte(modoConf, daqui(time.Hour), false))
		}
		var aceitos, falha, presos atomic.Int64
		var uma sync.Once
		for _, n := range nos[1:] {
			f := func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path == "/i/aceitar" {
					aceitos.Add(1)
				}
				if r.URL.Path != "/i/meta" || aceitos.Load() < 2 || falha.Load() == 2 {
					return false
				}
				presos.Add(1)
				for junto && presos.Load() < 2 { // os dois pedidos da conferência já chegaram
					time.Sleep(time.Millisecond)
				}
				uma.Do(func() {
					if junto {
						falha.Store(2)
						nos[2].travar(t, "k", v, reterAte(modoConf, daqui(2*time.Hour), false))
						falha.Store(1)
					}
				})
				http.Error(w, "caiu", 500)
				return true
			}
			n.filtro.Store(&f)
		}
		err := nos[0].c.mudarTrava(ctx, "bal", "k", v, reterAte(modoConf, daqui(90*time.Minute), false))
		for _, n := range nos {
			n.filtro.Store(nil)
		}
		if err == nil {
			t.Fatal("a conferência deveria falhar")
		}
		if x := nos[1].travaDe(t, "k", v); x.Modo != modoConf {
			t.Errorf("junto=%v: trava confirmada sumiu: %+v", junto, x)
		}
	}
}

// Uma exclusão sem marca, de servidor desatualizado, é recusada em um servidor
// no meio da exclusão certa. A certa, confirmada, não pode ser desfeita.
func TestExclusaoComMarcaNaoVolta(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	travarBalde(t, nos, RegraTrava{Modo: modoGov, Dias: 1})
	v := nos[0].por(t, "k", "um")
	nos[0].por(t, "k", "dois")
	cop, err := nos[0].c.registro(ctx, bVersoes, chaveVersao("bal", "k", v))
	if err != nil {
		t.Fatal(err)
	}
	semMarca := &Meta{B: cop.B, K: cop.K, V: versaoTroca(versaoTroca(cop.V)), Vid: v, Seq: cop.Seq, Del: true, Mod: time.Now().UnixMilli()}
	var uma sync.Once
	f := func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/i/confirmar" {
			uma.Do(func() {
				if err := nos[2].c.arm.confirmar(semMarca); !errors.Is(err, errTravada) {
					t.Error("aceitou a exclusão sem marca", err)
				}
			})
		}
		return false
	}
	nos[2].filtro.Store(&f)
	espera(t, nos[0].exclui("k", v, true), "")
	nos[2].filtro.Store(nil)
	repararTodos(t, nos)
	for _, n := range nos {
		espera(t, n.le("k", v), "NoSuchVersion")
		espera(t, n.le("k", ""), "dois")
	}
	integro(t, nos)
}

// O registro de uma "null" que já se foi não vale para a que veio depois.
func TestTravaDeOutraNull(t *testing.T) {
	reg, m := &Meta{}, &Meta{Vid: vidNulo, Seq: 7}
	if err := reg.porTrava(Trava{Guarda: "ON", Seq: 5}); err != nil {
		t.Fatal(err)
	}
	if x, err := travaDaVersao(reg, m); err != nil || x != (Trava{}) {
		t.Fatal(x, err)
	}
	m.Seq = 5
	if x, err := travaDaVersao(reg, m); err != nil || x.Guarda != "ON" {
		t.Fatal(x, err)
	}
}

// Em balde com trava, toda gravação vira versão, diga o que disser o
// versionamento: um servidor desatualizado pode tê-lo suspendido.
func TestTravaMantemVersoes(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		for _, st := range []string{"", versSuspenso} {
			travarBalde(t, nos, RegraTrava{})
			versionar(t, nos, st)
			v := nos[0].por(t, "k"+st, "um")
			if v == "" || v == vidNulo {
				t.Fatalf("%q: gravou sem versão: %q", st, v)
			}
			nos[0].por(t, "k"+st, "dois")
			espera(t, nos[0].le("k"+st, v), "um")
		}
	})
}

// A "null" de um dono é trocada depois da primeira conferência: a trava não pode
// ser confirmada.
func TestNullTrocadaDuranteTrava(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	nos[0].por(t, "k", "um")
	travarBalde(t, nos, RegraTrava{})
	nos[0].travar(t, "k", vidNulo, guarda("OFF")) // já é a "null" de verdade em todos
	so := nos[2].c.arm
	id := hexAleatorio(16)
	sha, _, err := so.gravarBlob(id, bytes.NewReader(make([]byte, tamCifrado(1))), "")
	if err != nil {
		t.Fatal(err)
	}
	var uma sync.Once
	f := func(_ http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/i/aceitar":
			uma.Do(func() { // como se a trava anterior não tivesse chegado aqui
				if err := so.db.Update(func(tx *bolt.Tx) error {
					w := &Meta{B: bVersoes, K: chaveVersao("bal", "k", vidNulo), Vid: vidNulo, V: proximaVersao(nil), Blob: id, Tam: 1, Sha: sha, Mod: time.Now().UnixMilli()}
					w.Seq = time.Now().UnixNano()
					_, _, err := so.trocarRegistro(tx, w)
					return err
				}); err != nil {
					t.Error(err)
				}
			})
		case "/i/meta":
			time.Sleep(100 * time.Millisecond) // a maioria responde antes dele
		}
		return false
	}
	nos[2].filtro.Store(&f)
	err = nos[0].c.mudarTrava(context.Background(), "bal", "k", vidNulo, reterAte(modoConf, daqui(time.Hour), false))
	nos[2].filtro.Store(nil)
	espera(t, codigo(err), "ServiceUnavailable")
}

func semEspera(nos []*noTeste) {
	for _, n := range nos {
		n.baldes.ttl = -time.Second
	}
}

// Enviar e remover o balde ao mesmo tempo: nunca os dois dão certo.
func TestRemoverBaldeDuranteEnvio(t *testing.T) {
	ctx := context.Background()
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		semEspera(nos)
		saiu, ficou := 0, 0
		for rod := range 60 {
			nome := fmt.Sprint("balde", rod)
			b := Balde{}
			if rod%3 > 0 {
				b = Balde{Versoes: versAtivo, Trava: &RegraTrava{Modo: modoConf, Dias: 1}}
			}
			if err := nos[0].criarBaldeCom(ctx, nome, b); err != nil {
				t.Fatal(err)
			}
			var envio, remocao error
			m := &Meta{B: nome, K: "k"}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				time.Sleep(time.Duration(rand.Intn(max(1, 3000*(len(nos)-1)/2))) * time.Microsecond)
				envio = nos[0].c.gravar(ctx, m, strings.NewReader("um"), 2, nil)
			}()
			go func() {
				defer wg.Done()
				time.Sleep(time.Duration(rand.Intn(1500)) * time.Microsecond)
				remocao = nos[len(nos)-1].removerBalde(ctx, nome)
			}()
			wg.Wait()
			if envio == nil && remocao == nil {
				t.Fatalf("rodada %d: envio e remoção confirmados", rod)
			}
			if remocao == nil {
				saiu++
			}
			if envio == nil {
				ficou++
				if _, err := nos[0].lerBalde(ctx, nome); err != nil {
					t.Fatal("o arquivo ficou sem balde", err)
				}
				if _, err := nos[len(nos)-1].c.ler(ctx, nome, "k"); err != nil {
					t.Fatal(err)
				}
			}
		}
		t.Log("saiu", saiu, "ficou", ficou)
	})
}

// O envio entra inteiro depois de a remoção ter visto o balde vazio.
func TestEnvioDepoisDaConferenciaDaRemocao(t *testing.T) {
	ctx := context.Background()
	for _, trava := range []*RegraTrava{nil, {}} {
		nos := subirTeste(t, 3, 3)
		semEspera(nos)
		if trava != nil {
			travarBalde(t, nos, *trava)
		}
		var marcas atomic.Int64
		var uma sync.Once
		f := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == "/i/prometer" && marcas.Add(1) == 2 { // a 1ª é a da marca
				uma.Do(func() { nos[0].por(t, "k", "um") })
			}
			return false
		}
		nos[2].filtro.Store(&f)
		err := nos[1].removerBalde(ctx, "bal")
		nos[2].filtro.Store(nil)
		espera(t, codigo(err), "BucketNotEmpty")
		espera(t, nos[1].le("k", ""), "um")
	}
}

// Uma queda deixa a marca da remoção: o balde segue gravável e removível.
func TestQuedaNaRemocaoDoBalde(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	semEspera(nos)
	marcar := func() {
		if err := nos[0].mudarBaldeSe(ctx, "bal", func(b *Balde) error { b.Saindo = "caiu"; return nil }); err != nil {
			t.Fatal(err)
		}
	}
	marcar()
	nos[1].por(t, "k", "um")
	if b, err := nos[2].lerBalde(ctx, "bal"); err != nil || b.Saindo != "" {
		t.Fatal(b, err)
	}
	espera(t, codigo(nos[2].removerBalde(ctx, "bal")), "BucketNotEmpty")
	nos[1].apagar(t, "k", "")
	marcar()
	espera(t, codigo(nos[2].removerBalde(ctx, "bal")), "")
}

// Remover o balde tira as travas de versões que já não existem, e só elas.
func TestRemoverBaldeLimpaTravas(t *testing.T) {
	ctx := context.Background()
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		semEspera(nos)
		travarBalde(t, nos, RegraTrava{})
		sobra := chaveVersao("bal", "k", vidNulo)
		if err := nos[0].c.mudarRegistro(ctx, bTravas, sobra, func(*Meta) (*Meta, error) {
			m := &Meta{}
			return m, m.porTrava(Trava{Guarda: "ON", Seq: 5, Op: "x"})
		}); err != nil {
			t.Fatal(err)
		}
		v := nos[0].por(t, "outro", "um")
		nos[0].travar(t, "outro", v, guarda("ON"))
		tem := func(chave string) bool {
			r, err := nos[0].c.registro(ctx, bTravas, chave)
			return err != nil || r.vivo()
		}
		if len(nos) > 1 {
			nos[2].fora.Store(true) // sem todos, não dá para saber
			nos[0].c.limparTravas(ctx, "bal")
			if !tem(sobra) {
				t.Fatal("limpou sem ouvir todos")
			}
			nos[2].fora.Store(false)
			for _, n := range nos[0].c.nos {
				n.foraAte.Store(0)
			}
		}
		nos[0].c.limparTravas(ctx, "bal")
		if tem(sobra) || !tem(chaveVersao("bal", "outro", v)) {
			t.Fatal("limpou errado")
		}
		espera(t, nos[0].exclui("outro", v, true), "AccessDenied")
		nos[0].travar(t, "outro", v, guarda("OFF"))
		espera(t, nos[0].exclui("outro", v, false), "")
		if err := errors.Join(nos[0].removerBalde(ctx, "bal"), nos[0].criarBaldeNome(ctx, "bal")); err != nil {
			t.Fatal(err)
		}
		nos[0].por(t, "k", "novo")
		espera(t, nos[0].le("k", ""), "novo")
	})
}

func TestXMLDeTravaExato(t *testing.T) {
	const ok = "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>2099-01-01T00:00:00Z</RetainUntilDate></Retention>"
	for x, quer := range map[string]string{
		ok: "",
		"<?xml version=\"1.0\"?>\n" + strings.Replace(ok, ">", " xmlns=\""+xmlnsS3+"\">\n ", 1) + "\n<!-- fim -->\n": "",
		strings.Replace(ok, "<Mode>", "<Mode>COMPLIANCE</Mode><Mode>", 1):                                            "MalformedXML",
		strings.Replace(ok, "<Mode>", "<x:Mode xmlns:x=\"urn:x\">COMPLIANCE</x:Mode><Mode>", 1):                      "MalformedXML",
		strings.Replace(ok, ">", " xmlns=\"urn:x\">", 1):                                                             "MalformedXML",
		strings.Replace(ok, "GOVERNANCE", "GOVERNANCE<b/>", 1):                                                       "MalformedXML",
		strings.Replace(ok, "GOVERNANCE", "GOV<b>x</b>ERNANCE", 1):                                                   "MalformedXML",
		strings.Replace(ok, "<Mode>", "lixo<Mode>", 1):                                                               "MalformedXML",
		ok + "lixo": "MalformedXML",
		ok + ok:     "MalformedXML",
		"lixo" + ok: "MalformedXML",
		"":          "MalformedXML",
	} {
		if err := lerXMLExato([]byte(x), &xmlRetencao{}); codigo(err) != quer {
			t.Errorf("%q: %v", x, err)
		}
	}
}

func TestExigirSoma(t *testing.T) {
	for _, c := range []struct {
		r    *http.Request
		quer bool
	}{
		{pedidoEtiq(""), false},
		{pedidoEtiq("", "Content-Md5", "x"), true},
		{pedidoEtiq("", "X-Amz-Checksum-Sha256", "x"), true},
		{pedidoEtiq("", "X-Amz-Trailer", "x-amz-checksum-crc32"), false},
		{pedidoEtiq("", "X-Amz-Trailer", "x-amz-checksum-crc32", "X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD"), false},
		{pedidoEtiq("", "X-Amz-Trailer", "x-amz-checksum-nada", "X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"), false},
		{pedidoEtiq("", "X-Amz-Trailer", "x-amz-checksum-crc32", "X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"), true},
	} {
		if (exigirSoma(c.r) == nil) != c.quer {
			t.Errorf("%v", c.r.Header)
		}
	}
}

// Travar, apagar, etiquetar, gravar e reparar ao acaso, com um servidor que sai
// e volta. O que teve COMPLIANCE confirmada está lá no fim, com o prazo inteiro.
func TestMassaDeTravas(t *testing.T) {
	ctx := context.Background()
	for rod := range 4 {
		nos := subirTeste(t, 3, 3)
		travarBalde(t, nos, RegraTrava{})
		type alvo struct{ k, v, s string }
		var alvos []alvo
		for i := range 24 {
			k, s := fmt.Sprint("k", i%6), fmt.Sprint(rod, "-", i)
			alvos = append(alvos, alvo{k, nos[0].por(t, k, s), s})
		}
		var mu sync.Mutex
		preso, sumiu := map[string]int64{}, map[string]bool{}
		var wg sync.WaitGroup
		for w := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				n := nos[w%2]
				for i := range 25 {
					if w == 0 && i%6 == 3 {
						nos[2].fora.Store(!nos[2].fora.Load())
						nos[1].c.reparar(ctx)
					}
					x := alvos[rand.Intn(len(alvos))]
					switch rand.Intn(5) {
					case 0:
						ate := daqui(time.Hour + time.Duration(rand.Intn(1000))*time.Minute)
						if n.c.mudarTrava(ctx, "bal", x.k, x.v, reterAte(modoConf, ate, true)) == nil {
							mu.Lock()
							preso[x.v] = max(preso[x.v], ate)
							mu.Unlock()
						}
					case 1, 2:
						if m, err := n.apagarObjeto(ctx, "bal", x.k, x.v, true); err == nil && m != nil {
							mu.Lock()
							sumiu[x.v] = true
							mu.Unlock()
						}
					case 3:
						n.c.ajustar(ctx, "bal", x.k, x.v, func(m *Meta) error { m.Etiq = map[string]string{"w": fmt.Sprint(w)}; return nil })
					case 4:
						m := &Meta{B: "bal", K: x.k}
						n.c.gravar(ctx, m, strings.NewReader("mais"), 4, nil)
					}
				}
			}()
		}
		wg.Wait()
		nos[2].fora.Store(false)
		repararTodos(t, nos)
		for _, x := range alvos {
			if ate := preso[x.v]; ate > 0 {
				if sumiu[x.v] {
					t.Fatalf("rodada %d: %s travada e apagada", rod, x.k)
				}
				for _, n := range nos {
					espera(t, n.le(x.k, x.v), x.s)
					if y := n.travaDe(t, x.k, x.v); y.Modo != modoConf || y.Ate < ate {
						t.Fatalf("rodada %d: %+v, confirmada até %d", rod, y, ate)
					}
				}
			} else if sumiu[x.v] {
				espera(t, nos[2].le(x.k, x.v), "NoSuchVersion")
			}
		}
		t.Log("travadas", len(preso), "apagadas", len(sumiu))
		for i := range 6 {
			concorda(t, nos, fmt.Sprint("k", i))
		}
		integro(t, nos)
	}
}

// Balde sem trava não paga por ela: nenhum pedido a mais aos outros servidores.
func TestExclusaoSemTravaNaoCustaMais(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	versionar(t, nos, versAtivo)
	v := nos[0].por(t, "k", "um")
	var q atomic.Int64
	for _, n := range nos[1:] {
		f := func(_ http.ResponseWriter, r *http.Request) bool {
			if r.URL.Query().Get("b") == bTravas || r.URL.Path == "/i/estado" || r.URL.Path == "/i/prometer" {
				q.Add(1)
			}
			return false
		}
		n.filtro.Store(&f)
	}
	nos[0].apagar(t, "k", v)
	if q.Load() != 0 {
		t.Fatal("pedidos a mais:", q.Load())
	}
}

// A versão travada desce ao porão e volta sem se perder.
func TestTravadaNoPorao(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 1, 1)
	a := nos[0]
	if err := a.c.arm.prepararPorao(t.TempDir(), 0); err != nil {
		t.Fatal(err)
	}
	a.c.arm.p.ritmo = 0
	travarBalde(t, nos, RegraTrava{Modo: modoConf, Dias: 1})
	sempre := float64(poraoSempre)
	if err := a.mudarBalde(ctx, "bal", func(b *Balde) { b.Porao = &sempre }, nil, 0); err != nil {
		t.Fatal(err)
	}
	v := a.por(t, "k", "um")
	a.por(t, "k", "dois")
	if q, _, err := a.descerParados(ctx); err != nil || q != 2 {
		t.Fatal(q, err)
	}
	espera(t, a.exclui("k", v, true), "AccessDenied")
	if err := a.esvaziarPorao(ctx); err != nil {
		t.Fatal(err)
	}
	a.c.arm.limparOrfaos()
	intacta(t, nos, "k", v, "um")
}
