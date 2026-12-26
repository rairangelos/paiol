package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Exemplo oficial da documentação da AWS para envio em blocos assinados.
func TestBlocosAssinadosAWS(t *testing.T) {
	a := &ctxAssin{
		chave:  chaveAssinatura("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "20130524", "us-east-1"),
		data:   "20130524T000000Z",
		escopo: "20130524/us-east-1/s3/aws4_request",
	}
	corpo := "10000;chunk-signature=ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648\r\n" + strings.Repeat("a", 65536) + "\r\n" +
		"400;chunk-signature=0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497\r\n" + strings.Repeat("a", 1024) + "\r\n" +
		"0;chunk-signature=b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9\r\n\r\n"
	ler := func(c string) (int, error) {
		l := &lerPartes{r: bufio.NewReader(strings.NewReader(c)), a: a, assinado: true, ant: "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9", trailer: map[string]string{}}
		b, err := io.ReadAll(l)
		return len(b), err
	}
	if n, err := ler(corpo); err != nil || n != 66560 {
		t.Fatal(n, err)
	}
	if _, err := ler(strings.Replace(corpo, "aaaa", "aaba", 1)); err == nil {
		t.Fatal("aceitou conteúdo adulterado")
	}
	if _, err := ler(corpo[:len(corpo)/2]); err == nil {
		t.Fatal("aceitou envio cortado")
	}
}

func TestCRC64NVME(t *testing.T) {
	h := novoCRC64()
	h.Write([]byte("123456789"))
	if s := hex.EncodeToString(h.Sum(nil)); s != "ae8b14860a799888" {
		t.Fatal(s)
	}
}

// Incluir um servidor deve mover só a parte dele, e a carga deve ficar equilibrada.
func TestDistribuicao(t *testing.T) {
	mk := func(n int) *Cluster {
		var u []string
		for i := range n {
			u = append(u, fmt.Sprintf("http://n%d", i))
		}
		return novoCluster(u, "http://n0", 3, nil, make([]byte, 32))
	}
	a, b := mk(5), mk(6)
	conta, movidos := map[string]int{}, 0
	const total = 6000
	for i := range total {
		k := fmt.Sprint("obj", i)
		antes := map[string]bool{}
		for _, n := range a.donos("b", k) {
			antes[n.url] = true
		}
		for _, n := range b.donos("b", k) {
			conta[n.url]++
			if !antes[n.url] {
				movidos++
				if n.url != "http://n5" {
					t.Fatal("moveu cópia entre servidores antigos")
				}
			}
		}
	}
	for u, n := range conta {
		if n < total/2*9/10 || n > total/2*11/10 {
			t.Fatal("desequilíbrio", u, n)
		}
	}
	if movidos > total*11/20 {
		t.Fatal("moveu demais", movidos)
	}
}

// Alguém no meio da rede altera a resposta de outro servidor do cluster.
func TestRespostaForjada(t *testing.T) {
	c := novoCluster([]string{"http://a", "http://b"}, "http://a", 1, nil, make([]byte, 32))
	modo := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := []byte(`{"b":"_chaves","k":"X","v":"1"}`)
		status := 200
		sig := c.assinarResposta(r.Header.Get("X-Paiol-Assinatura"), 200, b)
		switch modo {
		case "corpo":
			b = []byte(`{"b":"_chaves","k":"X","v":"9"}`)
		case "sumiu":
			status, b = 404, nil
		case "antiga":
			sig = c.assinarResposta("outro pedido", 200, b)
		case "sem":
			sig = ""
		}
		w.Header().Set("X-Paiol-Assinatura", sig)
		w.WriteHeader(status)
		w.Write(b)
	}))
	defer srv.Close()
	n := &No{url: srv.URL}
	if m, err := c.noMeta(context.Background(), n, "_chaves", "X"); err != nil || m.V != "1" {
		t.Fatal("legítima recusada", err)
	}
	for _, modo = range []string{"corpo", "sumiu", "antiga", "sem"} {
		if m, err := c.noMeta(context.Background(), n, "_chaves", "X"); err == nil {
			t.Fatal("aceitou resposta forjada:", modo, m)
		}
	}
}

func FuzzCorpoEmPartes(f *testing.F) {
	f.Add([]byte("5\r\nabcde\r\n0\r\nx-amz-checksum-crc32:AAAA\r\n\r\n"), true)
	f.Add([]byte("5;chunk-signature=00\r\nabcde\r\n0\r\n\r\n"), false)
	f.Fuzz(func(t *testing.T, b []byte, livre bool) {
		l := &lerPartes{r: bufio.NewReader(bytes.NewReader(b)), a: &ctxAssin{chave: []byte("k")}, assinado: !livre, exige: true, trailer: map[string]string{}}
		r, err := io.ReadAll(l)
		if len(r) > len(b) {
			t.Fatal("inventou dados")
		}
		if !livre && err == nil {
			t.Fatal("aceitou assinatura sem a chave")
		}
	})
}

func FuzzFaixa(f *testing.F) {
	f.Add("bytes=0-5", int64(10))
	f.Add("bytes=-5", int64(3))
	f.Fuzz(func(t *testing.T, h string, tam int64) {
		if tam < 0 || tam > maxTotal {
			return
		}
		de, ate, tem, err := lerFaixa(h, tam)
		if err == nil && (de < 0 || ate >= tam || (tem && de > ate)) {
			t.Fatal(h, tam, de, ate)
		}
	})
}

func FuzzAutenticar(f *testing.F) {
	s := &Servidor{cfg: &Config{Acesso: "raiz", Segredo: strings.Repeat("s", 40)}}
	f.Add("AWS4-HMAC-SHA256 Credential=raiz/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=00", "a=b&X-Amz-Date=1", "20260101T000000Z")
	f.Add("", "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=raiz/20260101/us-east-1/s3/aws4_request&X-Amz-Expires=60&X-Amz-Signature=", "")
	f.Fuzz(func(t *testing.T, az, q, data string) {
		r := httptest.NewRequest("GET", "/a/b", nil)
		r.URL.RawQuery = q
		r.Header.Set("Authorization", az)
		r.Header.Set("X-Amz-Date", data)
		r.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
		// Só a raiz existe aqui; outras chaves dariam consulta ao cluster.
		if strings.Contains(az+q, "PAIOL") {
			return
		}
		if quem, _, err := s.autenticar(r); err == nil && !quem.Anon {
			t.Fatal("entrou sem assinatura válida")
		}
	})
}
