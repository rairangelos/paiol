package main

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"io"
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
