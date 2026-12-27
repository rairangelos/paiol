package main

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

// Etiquetas de objeto (Meta.Etiq, uma lista por versão) e de balde (Balde.Etiq).

const (
	maxEtiqObjeto = 10
	maxEtiqBalde  = 50
)

var reEtiqueta = regexp.MustCompile(`^[\p{L}\p{Z}\p{N}_.:/=+\-@]*$`)

func erroEtiqueta(msg string) error { return &Erro{"InvalidTag", msg, 400} }

func conferirEtiqueta(k, v string) error {
	switch {
	case k == "" || utf8.RuneCountInString(k) > 128:
		return erroEtiqueta("A chave da etiqueta deve ter de 1 a 128 caracteres.")
	case utf8.RuneCountInString(v) > 256:
		return erroEtiqueta("O valor da etiqueta pode ter até 256 caracteres.")
	case !reEtiqueta.MatchString(k) || !reEtiqueta.MatchString(v):
		return erroEtiqueta("Etiquetas aceitam letras, números, espaços e os sinais + - = . _ : / @")
	case len(k) >= 4 && strings.EqualFold(k[:4], "aws:"):
		return erroEtiqueta("O prefixo aws: é reservado.")
	}
	return nil
}

func eMuitasEtiquetas(lim int) error {
	return &Erro{"BadRequest", fmt.Sprintf("São permitidas até %d etiquetas.", lim), 400}
}

// lerEtiquetas lê e confere o XML de etiquetas. Lista vazia devolve nil.
func lerEtiquetas(corpo []byte, lim int) (map[string]string, error) {
	type resto []struct{ XMLName xml.Name }
	var x struct {
		XMLName xml.Name `xml:"Tagging"`
		TagSet  []struct {
			Tag []struct {
				Key, Value []string
				Resto      resto `xml:",any"`
			}
			Resto resto `xml:",any"`
		}
		Resto resto `xml:",any"`
	}
	if xml.Unmarshal(corpo, &x) != nil || len(x.TagSet) != 1 || len(x.Resto)+len(x.TagSet[0].Resto) > 0 {
		return nil, eXML
	}
	ts := x.TagSet[0].Tag
	if len(ts) == 0 {
		return nil, nil
	}
	r := map[string]string{}
	for _, t := range ts {
		if len(t.Key) != 1 || len(t.Value) != 1 || len(t.Resto) > 0 {
			return nil, eXML
		}
		k, v := t.Key[0], t.Value[0]
		if err := conferirEtiqueta(k, v); err != nil {
			return nil, err
		}
		if _, tem := r[k]; tem {
			return nil, erroEtiqueta("Há etiquetas com a mesma chave.")
		}
		r[k] = v
	}
	if len(r) > lim {
		return nil, eMuitasEtiquetas(lim)
	}
	return r, nil
}

// textoEtiquetas devolve o x-amz-tagging do pedido. Alguns clientes o põem na
// consulta dos links assinados, em vez de no cabeçalho.
func textoEtiquetas(r *http.Request) (string, error) {
	vs := append([]string(nil), r.Header.Values("X-Amz-Tagging")...)
	for k, x := range r.URL.Query() {
		if strings.EqualFold(k, "x-amz-tagging") {
			vs = append(vs, x...)
		}
	}
	if len(vs) > 1 {
		return "", &Erro{"InvalidArgument", "Há mais de um x-amz-tagging.", 400}
	}
	return strings.Join(vs, ""), nil
}

// etiquetasDoPedido lê as etiquetas que vêm junto de uma gravação, no formato
// chave=valor&chave=valor. Sem nenhuma, devolve nil.
func etiquetasDoPedido(r *http.Request) (map[string]string, error) {
	t, err := textoEtiquetas(r)
	if err != nil || t == "" {
		return nil, err
	}
	q, err := url.ParseQuery(t)
	if err != nil {
		return nil, &Erro{"InvalidArgument", "x-amz-tagging deve vir como chave=valor&chave=valor, codificado como em uma URL.", 400}
	}
	if len(q) == 0 {
		return nil, nil
	}
	m := map[string]string{}
	for k, vs := range q {
		if len(vs) != 1 {
			return nil, &Erro{"InvalidArgument", "x-amz-tagging tem etiquetas com a mesma chave.", 400}
		}
		if err := conferirEtiqueta(k, vs[0]); err != nil {
			return nil, err
		}
		m[k] = vs[0]
	}
	if len(m) > maxEtiqObjeto {
		return nil, eMuitasEtiquetas(maxEtiqObjeto)
	}
	return m, nil
}

// etiquetasDaCopia escolhe entre as etiquetas da origem e as do pedido.
func etiquetasDaCopia(r *http.Request, src *Meta) (map[string]string, error) {
	switch r.Header.Get("X-Amz-Tagging-Directive") {
	case "REPLACE":
		return etiquetasDoPedido(r)
	case "", "COPY":
		if t, err := textoEtiquetas(r); err != nil {
			return nil, err
		} else if t != "" {
			return nil, &Erro{"InvalidArgument", "Para trocar as etiquetas na cópia, envie x-amz-tagging-directive: REPLACE.", 400}
		}
		return src.Etiq, nil
	}
	return nil, &Erro{"InvalidArgument", "x-amz-tagging-directive deve ser COPY ou REPLACE.", 400}
}

// temEtiquetas diz se todas as etiquetas pedidas estão lá, com o mesmo valor.
func temEtiquetas(tem, quer map[string]string) bool {
	for k, v := range quer {
		if x, ok := tem[k]; !ok || x != v {
			return false
		}
	}
	return true
}

func escreverEtiquetas(w http.ResponseWriter, etiq map[string]string) error {
	type xe struct{ Key, Value string }
	var x struct {
		XMLName xml.Name `xml:"Tagging"`
		X       string   `xml:"xmlns,attr"`
		TagSet  struct{ Tag []xe }
	}
	x.X = xmlnsS3
	for k, v := range etiq {
		x.TagSet.Tag = append(x.TagSet.Tag, xe{k, v})
	}
	sort.Slice(x.TagSet.Tag, func(i, j int) bool { return x.TagSet.Tag[i].Key < x.TagSet.Tag[j].Key })
	return escreverXML(w, 200, x)
}

// etiquetasObjeto atende GET, PUT e DELETE de ?tagging em um objeto.
func (s *Servidor) etiquetasObjeto(w http.ResponseWriter, r *http.Request, balde, chave string, bd *Balde, as *ctxAssin) error {
	ctx := r.Context()
	vid, err := versaoPedida(r.URL.Query())
	if err != nil {
		return err
	}
	porVid := func(m *Meta) {
		if m.Vid != "" || vid != "" || bd.Versoes != "" {
			w.Header().Set("X-Amz-Version-Id", m.versaoS3())
		}
	}
	if r.Method == "GET" {
		m, err := s.lerObjeto(ctx, balde, chave, vid)
		if err != nil {
			if m != nil {
				porVersao(w, m)
			}
			return err
		}
		porVid(m)
		return escreverEtiquetas(w, m.Etiq)
	}
	var etiq map[string]string
	status := 204
	if r.Method == "PUT" {
		corpo, err := lerPequeno(r, as, 128<<10)
		if err != nil {
			return err
		}
		if etiq, err = lerEtiquetas(corpo, maxEtiqObjeto); err != nil {
			return err
		}
		status = 200
	}
	m, err := s.c.ajustar(ctx, balde, chave, vid, func(m *Meta) error {
		if m.Marca {
			porVersao(w, m)
			return eMarcador
		}
		m.Etiq = etiq
		return nil
	})
	if errors.Is(err, errNaoExiste) && vid != "" {
		return eSemVersao
	} else if err != nil {
		return err
	}
	porVid(m)
	w.WriteHeader(status)
	return nil
}

func (s *Servidor) gravarEtiquetasBalde(w http.ResponseWriter, r *http.Request, nome string, as *ctxAssin) error {
	corpo, err := lerPequeno(r, as, 128<<10)
	if err != nil {
		return err
	}
	etiq, err := lerEtiquetas(corpo, maxEtiqBalde)
	if err != nil {
		return err
	}
	return s.mudarBalde(r.Context(), nome, func(b *Balde) { b.Etiq = etiq }, w, 204)
}
