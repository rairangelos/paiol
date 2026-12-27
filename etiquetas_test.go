package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

func xmlDe(pares ...string) string {
	var b strings.Builder
	for i := 0; i+1 < len(pares); i += 2 {
		b.WriteString("<Tag><Key>" + pares[i] + "</Key><Value>" + pares[i+1] + "</Value></Tag>")
	}
	return "<Tagging><TagSet>" + b.String() + "</TagSet></Tagging>"
}

func muitas(n int) (r []string) {
	for i := range n {
		r = append(r, fmt.Sprint("k", i), "v")
	}
	return
}

func codigo(err error) string {
	if err == nil {
		return ""
	}
	return paraErro(err).Cod
}

func TestLerEtiquetas(t *testing.T) {
	ç := strings.Repeat("ç", 128)
	for _, c := range []struct {
		nome, x, cod string
		lim, n       int
	}{
		{"uma", xmlDe("Ação 1", "a+b-c=d.e_f:g/h@i"), "", 10, 1},
		{"com namespace", `<Tagging xmlns="` + xmlnsS3 + `"><TagSet><Tag><Key>a</Key><Value></Value></Tag></TagSet></Tagging>`, "", 10, 1},
		{"valor vazio", xmlDe("a", ""), "", 10, 1},
		{"nenhuma", xmlDe(), "", 10, 0},
		{"tamanho máximo, em caracteres", xmlDe(ç, ç+ç), "", 10, 1},
		{"maiúsculas diferem", xmlDe("a", "1", "A", "1"), "", 10, 2},
		{"10 no objeto", xmlDe(muitas(10)...), "", 10, 10},
		{"11 no objeto", xmlDe(muitas(11)...), "BadRequest", 10, 0},
		{"50 no balde", xmlDe(muitas(50)...), "", 50, 50},
		{"51 no balde", xmlDe(muitas(51)...), "BadRequest", 50, 0},
		{"chave vazia", xmlDe("", "x"), "InvalidTag", 10, 0},
		{"chave longa", xmlDe(ç+"a", "x"), "InvalidTag", 10, 0},
		{"valor longo", xmlDe("a", ç+ç+"a"), "InvalidTag", 10, 0},
		{"sinal na chave", xmlDe("a*", "x"), "InvalidTag", 10, 0},
		{"quebra de linha", xmlDe("a", "x\ny"), "InvalidTag", 10, 0},
		{"emoji", xmlDe("a", "\U0001F33D"), "InvalidTag", 10, 0},
		{"reservada", xmlDe("aws:x", "y"), "InvalidTag", 10, 0},
		{"reservada em maiúsculas", xmlDe("AWS:x", "y"), "InvalidTag", 10, 0},
		{"aws: no valor pode", xmlDe("x", "aws:y"), "", 10, 1},
		{"repetida", xmlDe("a", "1", "a", "2"), "InvalidTag", 10, 0},
		{"sem Value", "<Tagging><TagSet><Tag><Key>a</Key></Tag></TagSet></Tagging>", "MalformedXML", 10, 0},
		{"duas Key", "<Tagging><TagSet><Tag><Key>a</Key><Key>b</Key><Value>c</Value></Tag></TagSet></Tagging>", "MalformedXML", 10, 0},
		{"sem TagSet", "<Tagging></Tagging>", "MalformedXML", 10, 0},
		{"dois TagSet", "<Tagging><TagSet></TagSet><TagSet></TagSet></Tagging>", "MalformedXML", 10, 0},
		{"elemento desconhecido", "<Tagging><TagSet><Outro/></TagSet></Tagging>", "MalformedXML", 10, 0},
		{"outra raiz", "<Delete></Delete>", "MalformedXML", 10, 0},
		{"cortado", "<Tagging><TagSet>", "MalformedXML", 10, 0},
		{"vazio", "", "MalformedXML", 10, 0},
	} {
		m, err := lerEtiquetas([]byte(c.x), c.lim)
		if codigo(err) != c.cod || len(m) != c.n {
			t.Errorf("%s: veio %d etiquetas e %v", c.nome, len(m), err)
		}
	}
}

func pedidoEtiq(consulta string, cab ...string) *http.Request {
	r := httptest.NewRequest("PUT", "/bal/k"+consulta, nil)
	for i := 0; i < len(cab); i += 2 {
		r.Header.Add(cab[i], cab[i+1])
	}
	return r
}

func TestEtiquetasDoCabecalho(t *testing.T) {
	const T = "X-Amz-Tagging"
	dez := strings.TrimSuffix(strings.Repeat("%s=v&", 10), "&")
	var ks []any
	for i := range 10 {
		ks = append(ks, fmt.Sprint("k", i))
	}
	dez = fmt.Sprintf(dez, ks...)
	for _, c := range []struct {
		r    *http.Request
		cod  string
		quer map[string]string
	}{
		{pedidoEtiq(""), "", nil},
		{pedidoEtiq("", T, ""), "", nil},
		{pedidoEtiq("", T, "a=1&b+c=%C3%A7%2B&d"), "", map[string]string{"a": "1", "b c": "ç+", "d": ""}},
		{pedidoEtiq("?x-amz-tagging=" + url.QueryEscape("a=1")), "", map[string]string{"a": "1"}},
		{pedidoEtiq("?X-Amz-Tagging=a%3D1", T, "b=1"), "InvalidArgument", nil},
		{pedidoEtiq("", T, "a=1", T, "b=1"), "InvalidArgument", nil},
		{pedidoEtiq("", T, "a=1&a=1"), "InvalidArgument", nil},
		{pedidoEtiq("", T, "a=%zz"), "InvalidArgument", nil},
		{pedidoEtiq("", T, "=x"), "InvalidTag", nil},
		{pedidoEtiq("", T, "a=%FF"), "InvalidTag", nil},
		{pedidoEtiq("", T, "aws%3Aa=1"), "InvalidTag", nil},
		{pedidoEtiq("", T, dez+"&x=1"), "BadRequest", nil},
	} {
		m := &Meta{}
		if err := lerCabecalhos(c.r, m); codigo(err) != c.cod || c.cod == "" && !maps.Equal(m.Etiq, c.quer) {
			t.Errorf("%v %v: veio %v, %v", c.r.URL, c.r.Header, m.Etiq, err)
		}
	}
	src := &Meta{Etiq: map[string]string{"o": "1"}}
	const D = "X-Amz-Tagging-Directive"
	for _, c := range []struct {
		r    *http.Request
		cod  string
		quer map[string]string
	}{
		{pedidoEtiq(""), "", src.Etiq},
		{pedidoEtiq("", D, "COPY"), "", src.Etiq},
		{pedidoEtiq("", D, "REPLACE"), "", nil},
		{pedidoEtiq("", D, "REPLACE", T, "n=2"), "", map[string]string{"n": "2"}},
		{pedidoEtiq("", T, "n=2"), "InvalidArgument", nil}, // não é ignorado em silêncio
		{pedidoEtiq("", D, "TROCAR"), "InvalidArgument", nil},
	} {
		if e, err := etiquetasDaCopia(c.r, src); codigo(err) != c.cod || !maps.Equal(e, c.quer) {
			t.Errorf("cópia %v: veio %v, %v", c.r.Header, e, err)
		}
	}
}

func TestTemEtiquetas(t *testing.T) {
	tem := map[string]string{"a": "1", "b": ""}
	for _, c := range []struct {
		quer map[string]string
		ok   bool
	}{{nil, true}, {map[string]string{"a": "1"}, true}, {map[string]string{"a": "1", "b": ""}, true}, {map[string]string{"a": "2"}, false}, {map[string]string{"c": ""}, false}} {
		if temEtiquetas(tem, c.quer) != c.ok {
			t.Error(c.quer)
		}
	}
	if temEtiquetas(nil, map[string]string{"a": ""}) {
		t.Error("sem etiquetas não casa")
	}
}

// etiquetar passa pela API; devolve o código do erro e o cabeçalho.
func (n *noTeste) etiquetar(metodo, k, vid, corpo string) (string, http.Header, string) {
	c := "/bal/" + k + "?tagging"
	if vid != "" {
		c += "&versionId=" + vid
	}
	r := httptest.NewRequest(metodo, c, strings.NewReader(corpo))
	w := httptest.NewRecorder()
	bd, err := n.balde(r.Context(), "bal")
	if err == nil {
		err = n.etiquetasObjeto(w, r, "bal", k, bd, &ctxAssin{})
	}
	return codigo(err), w.Header(), w.Body.String()
}

func (n *noTeste) poe(t *testing.T, k, vid string, pares ...string) {
	t.Helper()
	if cod, _, _ := n.etiquetar("PUT", k, vid, xmlDe(pares...)); cod != "" {
		t.Fatal("etiquetar", k, vid, cod)
	}
}

func (n *noTeste) ve(t *testing.T, k, vid, chave, valor string) {
	t.Helper()
	m, err := n.lerObjeto(context.Background(), "bal", k, vid)
	if err != nil {
		t.Fatal(k, vid, err)
	}
	if m.Etiq[chave] != valor {
		t.Fatalf("%s %s: veio %v, esperava %s=%s", k, vid, m.Etiq, chave, valor)
	}
}

func TestEtiquetasPorVersao(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		a, z := nos[0], nos[len(nos)-1]
		a.por(t, "k", "antigo")
		a.poe(t, "k", "", "e", "antiga")
		z.ve(t, "k", "", "e", "antiga")
		versionar(t, nos, versAtivo)
		v1 := a.por(t, "k", "um")
		z.ve(t, "k", vidNulo, "e", "antiga")
		z.ve(t, "k", "", "e", "") // gravação nova não herda
		antes, _ := a.lerObjeto(context.Background(), "bal", "k", v1)
		a.poe(t, "k", v1, "e", "um")
		v2 := a.por(t, "k", "dois")
		a.poe(t, "k", "", "e", "dois")
		a.poe(t, "k", v1, "e", "um de novo")
		z.ve(t, "k", "", "e", "dois")
		m, _ := z.lerObjeto(context.Background(), "bal", "k", v1)
		if m.Mod != antes.Mod || m.ETag != antes.ETag || m.Vid != v1 || m.Seq != antes.Seq {
			t.Fatal("etiquetar mudou mais que as etiquetas", m, antes)
		}
		if l, _, _ := z.lista(t, "", "", "", "", 100); len(l) != 3 {
			t.Fatal("etiquetar criou versão", l)
		}
		a.apagar(t, "k", v2) // a anterior volta com as etiquetas dela
		z.ve(t, "k", "", "e", "um de novo")
		cod, h, x := z.etiquetar("GET", "k", "", "")
		espera(t, cod+h.Get("X-Amz-Version-Id"), v1)
		if !strings.Contains(x, "<Tag><Key>e</Key><Value>um de novo</Value></Tag>") {
			t.Fatal(x)
		}
		mk := a.apagar(t, "k", "").Vid
		for _, metodo := range []string{"GET", "PUT", "DELETE"} {
			cod, _, _ = z.etiquetar(metodo, "k", "", xmlDe("a", "b"))
			espera(t, cod, "NoSuchKey")
			cod, h, _ = z.etiquetar(metodo, "k", mk, xmlDe("a", "b"))
			espera(t, cod+h.Get("X-Amz-Delete-Marker"), "MethodNotAllowedtrue")
			cod, _, _ = z.etiquetar(metodo, "k", v2, xmlDe("a", "b"))
			espera(t, cod, "NoSuchVersion")
		}
		a.apagar(t, "k", mk)
		cod, h, _ = z.etiquetar("DELETE", "k", v1, "")
		espera(t, cod+h.Get("X-Amz-Version-Id"), v1)
		a.ve(t, "k", "", "e", "")
		a.ve(t, "k", vidNulo, "e", "antiga")
		espera(t, z.le("k", ""), "um")
		repararTodos(t, nos)
		integro(t, nos)
	})
}

// Quem estava fora recebe as etiquetas pelo reparo, mesmo já tendo o arquivo.
func TestEtiquetasEReparo(t *testing.T) {
	nos := subirTeste(t, 3, 3)
	a, c := nos[0], nos[2]
	a.por(t, "velho", "x")
	versionar(t, nos, versAtivo)
	v1 := a.por(t, "k", "um")
	a.por(t, "k", "dois")
	c.fora.Store(true)
	a.poe(t, "velho", "", "e", "1")
	a.poe(t, "k", v1, "e", "2")
	a.poe(t, "k", "", "e", "3")
	c.fora.Store(false)
	repararTodos(t, nos)
	for _, x := range []struct{ b, k, v string }{{"bal", "velho", "1"}, {bVersoes, chaveVersao("bal", "velho", vidNulo), "1"}, {bVersoes, chaveVersao("bal", "k", v1), "2"}, {"bal", "k", "3"}} {
		if m, err := c.c.arm.meta(x.b, x.k); err != nil || m == nil || m.Etiq["e"] != x.v {
			t.Fatalf("%q: %v %v", x.k, m, err)
		}
	}
	integro(t, nos)
}

// Uma gravação já começada leu o objeto antigo antes das etiquetas, e termina depois.
func TestEtiquetaEmObjetoAntigoComGravacaoNova(t *testing.T) {
	ctx := context.Background()
	nos := subirTeste(t, 3, 3)
	a := nos[0]
	a.por(t, "k", "antigo")
	versionar(t, nos, versAtivo)
	lido, err := a.c.registro(ctx, "bal", "k")
	if err != nil {
		t.Fatal(err)
	}
	novo := &Meta{B: "bal", K: "k", V: proximaVersao(lido), ETag: "x"}
	novo.numerar(versAtivo)
	a.poe(t, "k", "", "e", "1")
	for _, m := range []*Meta{lido.comoVersao(), novo} { // o resto de publicar
		if err := a.c.espalhar(ctx, m, a.c.donos("bal", "k")); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range nos {
		n.ve(t, "k", vidNulo, "e", "1")
		n.ve(t, "k", "", "e", "")
		espera(t, n.le("k", vidNulo), "antigo")
	}
	repararTodos(t, nos)
	integro(t, nos)
}

// Etiquetar e gravar ao mesmo tempo: nenhuma gravação se desfaz, e cada
// versão fica com o conteúdo e a etiqueta dela.
func TestEtiquetasEGravacoesSimultaneas(t *testing.T) {
	emAmbos(t, func(t *testing.T, nos []*noTeste) {
		nos[0].por(t, "k", "antigo")
		versionar(t, nos, versAtivo)
		vids := make([]string, 12)
		var wg sync.WaitGroup
		for i := range vids {
			wg.Add(2)
			n := nos[i%len(nos)]
			go func() {
				defer wg.Done()
				m, s := &Meta{B: "bal", K: "k"}, fmt.Sprint("texto", i)
				if err := n.c.gravar(context.Background(), m, strings.NewReader(s), int64(len(s)), nil); err != nil {
					t.Error(err)
					return
				}
				vids[i] = m.Vid
				if cod, _, _ := n.etiquetar("PUT", "k", m.Vid, xmlDe("i", fmt.Sprint(i))); cod != "" {
					t.Error(cod)
				}
			}()
			go func() {
				defer wg.Done()
				if cod, _, _ := n.etiquetar("PUT", "k", vidNulo, xmlDe("i", "nula")); cod != "" {
					t.Error(cod)
				}
			}()
		}
		wg.Wait()
		if t.Failed() {
			t.FailNow()
		}
		repararTodos(t, nos)
		for _, n := range nos {
			for i, v := range vids {
				espera(t, n.le("k", v), fmt.Sprint("texto", i))
				n.ve(t, "k", v, "i", fmt.Sprint(i))
			}
			n.ve(t, "k", vidNulo, "i", "nula")
			if l, _, _ := n.lista(t, "", "", "", "", 100); len(l) != 13 {
				t.Fatal(l)
			}
		}
		integro(t, nos)
	})
}

func TestEtiquetasNoPorao(t *testing.T) {
	ctx := context.Background()
	s, err := montar(&Config{Dados: t.TempDir(), Porao: t.TempDir(), Mestra: make([]byte, 32), Servidores: []string{"local"}, Eu: "local", Copias: 1, MaxPedidos: 9})
	if err != nil {
		t.Fatal(err)
	}
	defer s.c.arm.db.Close()
	n := &noTeste{Servidor: s}
	sempre := float64(poraoSempre)
	if err := errors.Join(s.criarBaldeNome(ctx, "bal"), s.mudarBalde(ctx, "bal", func(b *Balde) { b.Porao = &sempre }, nil, 0)); err != nil {
		t.Fatal(err)
	}
	n.por(t, "k", "um")
	n.poe(t, "k", "", "e", "1")
	if q, _, err := s.descerParados(ctx); err != nil || q != 1 {
		t.Fatal(q, err)
	}
	n.ve(t, "k", "", "e", "1")
	n.poe(t, "k", "", "e", "2") // etiquetar não traz de volta nem perde o arquivo
	n.ve(t, "k", "", "e", "2")
	if f, _ := s.c.arm.frios(); f != 1 {
		t.Fatal("saiu do porão", f)
	}
	espera(t, n.le("k", ""), "um")
	integro(t, []*noTeste{n})
}
