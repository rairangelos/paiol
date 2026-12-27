package main

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const formatoData = "20060102T150405Z"

// Chave é uma credencial de acesso com permissão limitada a certos baldes.
type Chave struct {
	ID      string   `json:"id"`
	Nome    string   `json:"nome"`
	Segredo []byte   `json:"segredo"` // cifrado pela chave mestra
	Baldes  []string `json:"baldes"`  // aceita curinga: "fotos-*"
	Nivel   string   `json:"nivel"`   // leitura | escrita
	Criada  int64    `json:"criada"`
}

// Quem é o autor de um pedido.
type Quem struct {
	ID    string
	Admin bool
	Anon  bool
	chave *Chave
}

func (q *Quem) alcanca(balde string) bool {
	if q.Admin {
		return true
	}
	if q.chave == nil {
		return false
	}
	for _, p := range q.chave.Baldes {
		if ok, _ := path.Match(p, balde); ok {
			return true
		}
	}
	return false
}
func (q *Quem) podeLer(b string) bool { return q.alcanca(b) }
func (q *Quem) podeEscrever(b string) bool {
	return q.alcanca(b) && (q.Admin || q.chave.Nivel == "escrita")
}

type itemCache[T any] struct {
	v   T
	ate time.Time
}

type cache[T any] struct {
	mu  sync.Mutex
	m   map[string]itemCache[T]
	ttl time.Duration
}

func (c *cache[T]) pegar(k string) (v T, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	x, ok := c.m[k]
	if !ok || time.Now().After(x.ate) {
		return v, false
	}
	return x.v, true
}
func (c *cache[T]) por(k string, v T) { c.porDesde(k, v, time.Now()) }

// porDesde conta o prazo a partir de ini, para quando ler o valor pode demorar.
func (c *cache[T]) porDesde(k string, v T, ini time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil || len(c.m) > 10000 {
		c.m = map[string]itemCache[T]{}
	}
	c.m[k] = itemCache[T]{v, ini.Add(c.ttl)}
}
func (c *cache[T]) tirar(k string) { c.mu.Lock(); delete(c.m, k); c.mu.Unlock() }

type credencial struct {
	quem    *Quem
	segredo string
}

func (s *Servidor) credencial(ctx context.Context, id string) (credencial, error) {
	if hmac.Equal([]byte(id), []byte(s.cfg.Acesso)) {
		return credencial{&Quem{ID: id, Admin: true}, s.cfg.Segredo}, nil
	}
	if x, ok := s.chaves.pegar(id); ok {
		return x, nil
	}
	if len(id) != 20 || strings.Trim(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") != "" {
		return credencial{}, eChaveInvalida
	}
	m, err := s.c.ler(ctx, bChaves, id)
	if errors.Is(err, errNaoExiste) {
		return credencial{}, eChaveInvalida
	} else if err != nil {
		return credencial{}, err
	}
	var k Chave
	if err := json.Unmarshal(m.Dados, &k); err != nil {
		return credencial{}, err
	}
	seg, err := desembrulhar(s.kekChaves, k.Segredo, "chave\x00"+k.ID)
	if err != nil {
		return credencial{}, err
	}
	x := credencial{&Quem{ID: id, chave: &k}, string(seg)}
	s.chaves.por(id, x)
	return x, nil
}

func codURI(s string, barra bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == '~' || (c == '/' && !barra) {
			b.WriteByte(c)
		} else {
			const h = "0123456789ABCDEF"
			b.Write([]byte{'%', h[c>>4], h[c&15]})
		}
	}
	return b.String()
}

func consultaCanonica(bruta string) (string, error) {
	var ps []string
	for _, p := range strings.Split(bruta, "&") {
		if p == "" {
			continue
		}
		k, v, _ := strings.Cut(p, "=")
		k, e1 := url.QueryUnescape(k)
		v, e2 := url.QueryUnescape(v)
		if e1 != nil || e2 != nil {
			return "", ePedido
		}
		if k == "X-Amz-Signature" {
			continue
		}
		ps = append(ps, codURI(k, true)+"="+codURI(v, true))
	}
	sort.Strings(ps)
	return strings.Join(ps, "&"), nil
}

func chaveAssinatura(segredo, data, regiao string) []byte {
	return hmac256(hmac256(hmac256(hmac256([]byte("AWS4"+segredo), data), regiao), "s3"), "aws4_request")
}

func assinaturaV4(r *http.Request, assinados []string, sha, amzData, escopo string, chave []byte) (string, error) {
	q, err := consultaCanonica(r.URL.RawQuery)
	if err != nil {
		return "", err
	}
	var hs strings.Builder
	for _, h := range assinados {
		var v string
		switch h {
		case "host":
			v = r.Host
		case "content-length":
			v = strconv.FormatInt(r.ContentLength, 10)
		default:
			v = strings.Join(r.Header.Values(h), ",")
		}
		hs.WriteString(h + ":" + strings.Join(strings.Fields(v), " ") + "\n")
	}
	can := r.Method + "\n" + codURI(r.URL.Path, false) + "\n" + q + "\n" + hs.String() + "\n" + strings.Join(assinados, ";") + "\n" + sha
	return hex.EncodeToString(hmac256(chave, "AWS4-HMAC-SHA256\n"+amzData+"\n"+escopo+"\n"+sha256hex([]byte(can)))), nil
}

type ctxAssin struct {
	chave          []byte
	data, escopo   string
	semente, corpo string
}

// autenticar confere a assinatura AWS V4 (cabeçalho ou link assinado).
func (s *Servidor) autenticar(r *http.Request) (*Quem, *ctxAssin, error) {
	q := r.URL.Query()
	az := r.Header.Get("Authorization")
	link := q.Has("X-Amz-Algorithm") || q.Has("X-Amz-Signature")
	if az == "" && !link {
		if q.Has("AWSAccessKeyId") {
			return nil, nil, eAssinaturaV2
		}
		return &Quem{ID: "anonimo", Anon: true}, &ctxAssin{corpo: r.Header.Get("X-Amz-Content-Sha256")}, nil
	}
	if az != "" && link {
		return nil, nil, ePedido
	}
	var cred, assin, sh, data, sha string
	if link {
		if q.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" {
			return nil, nil, eAssinaturaV2
		}
		cred, assin, sh, data = q.Get("X-Amz-Credential"), q.Get("X-Amz-Signature"), q.Get("X-Amz-SignedHeaders"), q.Get("X-Amz-Date")
		sha = "UNSIGNED-PAYLOAD"
		if v := r.Header.Get("X-Amz-Content-Sha256"); v != "" {
			sha = v
		} else if v := q.Get("X-Amz-Content-Sha256"); v != "" {
			sha = v
		}
	} else {
		resto, ok := strings.CutPrefix(az, "AWS4-HMAC-SHA256")
		if !ok {
			return nil, nil, eAssinaturaV2
		}
		for _, p := range strings.Split(resto, ",") {
			k, v, _ := strings.Cut(strings.TrimSpace(p), "=")
			switch k {
			case "Credential":
				cred = v
			case "SignedHeaders":
				sh = v
			case "Signature":
				assin = v
			}
		}
		if data = r.Header.Get("X-Amz-Date"); data == "" {
			if t, err := http.ParseTime(r.Header.Get("Date")); err == nil {
				data = t.UTC().Format(formatoData)
			}
		}
		if sha = r.Header.Get("X-Amz-Content-Sha256"); sha == "" {
			return nil, nil, ePedido
		}
	}
	ps := strings.Split(cred, "/")
	if len(ps) != 5 || ps[3] != "s3" || ps[4] != "aws4_request" {
		return nil, nil, eAutorizacaoMalFeita
	}
	t, err := time.Parse(formatoData, data)
	if err != nil || data[:8] != ps[1] {
		return nil, nil, eAutorizacaoMalFeita
	}
	idade := time.Since(t)
	if link {
		exp, err := strconv.Atoi(q.Get("X-Amz-Expires"))
		if err != nil || exp < 1 || exp > 604800 {
			return nil, nil, eAutorizacaoMalFeita
		}
		if idade < -15*time.Minute || idade > time.Duration(exp)*time.Second {
			return nil, nil, eLinkVencido
		}
	} else if idade > 15*time.Minute || idade < -15*time.Minute {
		return nil, nil, eRelogio
	}
	assinados := strings.Split(sh, ";")
	tem := map[string]bool{}
	for i, h := range assinados {
		if h != strings.ToLower(h) || (i > 0 && assinados[i-1] >= h) {
			return nil, nil, eAutorizacaoMalFeita
		}
		tem[h] = true
	}
	if !tem["host"] {
		return nil, nil, eAutorizacaoMalFeita
	}
	for h := range r.Header {
		if h = strings.ToLower(h); strings.HasPrefix(h, "x-amz-") && !tem[h] {
			return nil, nil, eCabecalhoSemAssinatura
		}
	}
	cr, err := s.credencial(r.Context(), ps[0])
	if err != nil {
		return nil, nil, err
	}
	escopo := strings.Join(ps[1:], "/")
	ch := chaveAssinatura(cr.segredo, ps[1], ps[2])
	calc, err := assinaturaV4(r, assinados, sha, data, escopo, ch)
	if err != nil {
		return nil, nil, err
	}
	if !hmac.Equal([]byte(calc), []byte(assin)) {
		return nil, nil, eAssinatura
	}
	return cr.quem, &ctxAssin{ch, data, escopo, assin, sha}, nil
}

// assinarPedido é o lado cliente, usado pela linha de comando do Paiol.
func assinarPedido(r *http.Request, corpo []byte, acesso, segredo, regiao string) {
	data := time.Now().UTC().Format(formatoData)
	sha := sha256hex(corpo)
	r.Host = r.URL.Host
	r.Header.Set("X-Amz-Date", data)
	r.Header.Set("X-Amz-Content-Sha256", sha)
	sh := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	escopo := data[:8] + "/" + regiao + "/s3/aws4_request"
	a, _ := assinaturaV4(r, sh, sha, data, escopo, chaveAssinatura(segredo, data[:8], regiao))
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+acesso+"/"+escopo+", SignedHeaders="+strings.Join(sh, ";")+", Signature="+a)
}

// ---------- corpo do pedido ----------

var somas = map[string]func() hash.Hash{
	"crc32":     func() hash.Hash { return crc32.NewIEEE() },
	"crc32c":    func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.Castagnoli)) },
	"crc64nvme": func() hash.Hash { return novoCRC64() },
	"sha1":      sha1.New,
	"sha256":    sha256.New,
}

var tabNVME = crc64.MakeTable(0x9a6c9329ac4bc9b5)

func novoCRC64() hash.Hash { return crc64.New(tabNVME) }

// lerPartes entende o formato aws-chunked (assinado ou não, com ou sem trailer).
type lerPartes struct {
	r        *bufio.Reader
	a        *ctxAssin
	assinado bool
	ant      string
	resta    int64
	sigAtual string
	h        hash.Hash
	dentro   bool
	fim      bool
	trailer  map[string]string
	exige    bool // o cliente prometeu um trailer
}

func (l *lerPartes) linha() (string, error) {
	b, err := l.r.ReadSlice('\n')
	if err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return "", err
	}
	return strings.TrimRight(string(b), "\r\n"), nil
}

func (l *lerPartes) fecharParte() error {
	if !l.assinado {
		return nil
	}
	s := hex.EncodeToString(hmac256(l.a.chave, "AWS4-HMAC-SHA256-PAYLOAD\n"+l.a.data+"\n"+l.a.escopo+"\n"+l.ant+"\n"+sha256hex(nil)+"\n"+hex.EncodeToString(l.h.Sum(nil))))
	if !hmac.Equal([]byte(s), []byte(l.sigAtual)) {
		return eAssinatura
	}
	l.ant = s
	return nil
}

func (l *lerPartes) Read(p []byte) (int, error) {
	if l.fim {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	for l.resta == 0 {
		if l.dentro {
			if s, err := l.linha(); err != nil {
				return 0, err
			} else if s != "" {
				return 0, ePedido
			}
			if err := l.fecharParte(); err != nil {
				return 0, err
			}
			l.dentro = false
		}
		s, err := l.linha()
		if err != nil {
			return 0, err
		}
		n, ext, _ := strings.Cut(s, ";")
		l.sigAtual = strings.TrimPrefix(ext, "chunk-signature=")
		tam, err := strconv.ParseInt(n, 16, 64)
		if err != nil || tam < 0 {
			return 0, ePedido
		}
		l.h = sha256.New()
		if tam == 0 {
			if err := l.fecharParte(); err != nil {
				return 0, err
			}
			if err := l.lerTrailer(); err != nil {
				return 0, err
			}
			l.fim = true
			return 0, io.EOF
		}
		l.resta, l.dentro = tam, true
	}
	if int64(len(p)) > l.resta {
		p = p[:l.resta]
	}
	n, err := l.r.Read(p)
	l.h.Write(p[:n])
	l.resta -= int64(n)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (l *lerPartes) lerTrailer() error {
	var can strings.Builder
	sig := ""
	for i := 0; ; i++ {
		s, err := l.linha()
		if err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		if s == "" {
			break
		}
		k, v, ok := strings.Cut(s, ":")
		if !ok || i > 20 {
			return ePedido
		}
		k, v = strings.ToLower(strings.TrimSpace(k)), strings.TrimSpace(v)
		if k == "x-amz-trailer-signature" {
			sig = v
			continue
		}
		l.trailer[k] = v
		can.WriteString(k + ":" + v + "\n")
	}
	if l.assinado && l.exige {
		s := hex.EncodeToString(hmac256(l.a.chave, "AWS4-HMAC-SHA256-TRAILER\n"+l.a.data+"\n"+l.a.escopo+"\n"+l.ant+"\n"+sha256hex([]byte(can.String()))))
		if !hmac.Equal([]byte(s), []byte(sig)) {
			return eAssinatura
		}
	}
	return nil
}

// Corpo entrega o conteúdo real e, no fim, confere tudo o que o cliente
// declarou: SHA-256 assinado, Content-MD5 e checksums.
type Corpo struct {
	r       io.Reader
	Tam     int64
	sha     hash.Hash
	shaEsp  string
	md5     hash.Hash
	md5Esp  string
	algo    string
	soma    hash.Hash
	somaEsp string
	trailer *lerPartes
	SomaB64 string
	fim     error
}

func novoCorpo(r *http.Request, a *ctxAssin) (*Corpo, error) {
	c := &Corpo{r: r.Body, Tam: r.ContentLength}
	switch {
	case strings.HasPrefix(a.corpo, "STREAMING-"):
		l := &lerPartes{r: bufio.NewReaderSize(r.Body, 64<<10), a: a, ant: a.semente, trailer: map[string]string{}}
		switch a.corpo {
		case "STREAMING-AWS4-HMAC-SHA256-PAYLOAD":
			l.assinado = true
		case "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER":
			l.assinado, l.exige = true, true
		case "STREAMING-UNSIGNED-PAYLOAD-TRAILER":
			l.exige = true
		default:
			return nil, eNaoImplementado
		}
		if l.assinado && a.chave == nil {
			return nil, ePedido
		}
		t, err := strconv.ParseInt(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 64)
		if err != nil || t < 0 {
			return nil, eSemTamanho
		}
		c.r, c.Tam, c.trailer = l, t, l
	case a.corpo == "UNSIGNED-PAYLOAD" || a.corpo == "":
	default:
		if len(a.corpo) != 64 {
			return nil, ePedido
		}
		c.sha, c.shaEsp = sha256.New(), a.corpo
	}
	if v := r.Header.Get("Content-Md5"); v != "" {
		if b, err := base64.StdEncoding.DecodeString(v); err != nil || len(b) != 16 {
			return nil, eMD5
		}
		c.md5, c.md5Esp = md5.New(), v
	}
	for alg, f := range somas {
		nome := "x-amz-checksum-" + alg
		if v := r.Header.Get(nome); v != "" {
			c.algo, c.somaEsp, c.soma = alg, v, f()
		} else if c.trailer != nil && strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Amz-Trailer")), nome) {
			c.algo, c.soma = alg, f()
		}
	}
	return c, nil
}

func (c *Corpo) Read(p []byte) (int, error) {
	if c.fim != nil {
		return 0, c.fim
	}
	n, err := c.r.Read(p)
	for _, h := range []hash.Hash{c.sha, c.md5, c.soma} {
		if h != nil {
			h.Write(p[:n])
		}
	}
	if err == io.EOF {
		err = c.conferir()
	}
	if err != nil {
		c.fim = err
	}
	return n, err
}

func (c *Corpo) conferir() error {
	if c.sha != nil && hex.EncodeToString(c.sha.Sum(nil)) != c.shaEsp {
		return eSHA
	}
	if c.md5 != nil && base64.StdEncoding.EncodeToString(c.md5.Sum(nil)) != c.md5Esp {
		return eMD5
	}
	if c.soma != nil {
		c.SomaB64 = base64.StdEncoding.EncodeToString(c.soma.Sum(nil))
		if c.somaEsp == "" {
			c.somaEsp = c.trailer.trailer["x-amz-checksum-"+c.algo]
		}
		if c.SomaB64 != c.somaEsp {
			return eMD5
		}
	}
	return io.EOF
}

// corpoComPrazo derruba quem manda dados a conta-gotas para prender conexões.
type corpoComPrazo struct {
	r  io.Reader
	rc *http.ResponseController
}

func (c *corpoComPrazo) Read(p []byte) (int, error) {
	c.rc.SetReadDeadline(time.Now().Add(60 * time.Second))
	return c.r.Read(p)
}

type saidaComPrazo struct {
	w  io.Writer
	rc *http.ResponseController
}

func (s *saidaComPrazo) Write(p []byte) (int, error) {
	s.rc.SetWriteDeadline(time.Now().Add(60 * time.Second))
	return s.w.Write(p)
}
