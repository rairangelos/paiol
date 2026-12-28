package main

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Baldes internos: o "_" no início nunca é aceito em nome de balde comum.
const (
	bBaldes = "_baldes"
	bChaves = "_chaves"
	bEnvios = "_envios"
	bPartes = "_partes"

	maxPut   = 5 << 30
	maxTotal = 5 << 40
	minParte = 5 << 20
	xmlnsS3  = "http://s3.amazonaws.com/doc/2006-03-01/"
	dataISO  = "2006-01-02T15:04:05.000Z"
)

type Balde struct {
	Criado  int64             `json:"criado"`
	Publico bool              `json:"publico,omitempty"`
	Porao   *float64          `json:"porao,omitempty"` // dias; nil = padrão da instalação, 0 = desligado
	Cors    []RegraCors       `json:"cors,omitempty"`
	Versoes string            `json:"versoes,omitempty"` // Enabled, Suspended ou vazio (nunca ligado)
	Etiq    map[string]string `json:"etiq,omitempty"`
	Trava   *RegraTrava       `json:"trava,omitempty"` // trava de objetos; nil = desligada
	// Saindo marca, em cluster, a remoção em curso. Quem grava no balde a tira, e
	// a remoção desiste. Se uma queda a deixar para trás, não atrapalha nada.
	Saindo string `json:"saindo,omitempty"`
}

type RegraCors struct {
	ID      string   `xml:"ID,omitempty" json:"id,omitempty"`
	Origens []string `xml:"AllowedOrigin" json:"origens"`
	Metodos []string `xml:"AllowedMethod" json:"metodos"`
	Cabecs  []string `xml:"AllowedHeader" json:"cabecalhos,omitempty"`
	Expoe   []string `xml:"ExposeHeader" json:"expoe,omitempty"`
	Idade   int      `xml:"MaxAgeSeconds,omitempty" json:"idade,omitempty"`
}

type xmlCors struct {
	XMLName xml.Name    `xml:"CORSConfiguration"`
	Regras  []RegraCors `xml:"CORSRule"`
}

type Servidor struct {
	cfg        *Config
	c          *Cluster
	kekChaves  []byte
	chaves     cache[credencial]
	baldes     cache[*Balde]
	vagas      chan struct{}
	anonimos   chan struct{} // teto separado, para o público não ocupar tudo
	saude      cache[bool]
	varrendo   sync.Mutex
	esvaziando atomic.Bool
}

func novoServidor(cfg *Config, c *Cluster) *Servidor {
	s := &Servidor{cfg: cfg, c: c, kekChaves: derivar(cfg.Mestra, "chaves"), vagas: make(chan struct{}, cfg.MaxPedidos), anonimos: make(chan struct{}, max(cfg.MaxPedidos/2, 1))}
	s.chaves.ttl = 5 * time.Second
	s.baldes.ttl = 5 * time.Second
	s.saude.ttl = 2 * time.Second
	c.versiona = func(ctx context.Context, balde string, agora bool) (string, error) {
		ler := s.balde
		if agora || c.unico() {
			ler = s.lerBalde // com um servidor, a consulta é local e barata
		}
		b, err := ler(ctx, balde)
		if err != nil {
			return "", err
		}
		return b.Versoes, nil
	}
	c.regraTrava = func(ctx context.Context, balde string) (*RegraTrava, error) {
		ler := s.balde
		if c.unico() {
			ler = s.lerBalde
		}
		b, err := ler(ctx, balde)
		if err != nil {
			return nil, err
		}
		return b.Trava, nil
	}
	c.segura = s.segurarBalde
	return s
}

type resposta struct {
	http.ResponseWriter
	status int
	bytes  int64
}

// fimCorpo anota se o corpo do pedido foi lido até o fim.
type fimCorpo struct {
	r   io.Reader
	fim bool
}

func (f *fimCorpo) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	f.fim = f.fim || err == io.EOF
	return n, err
}

func (r *resposta) WriteHeader(s int) {
	http.NewResponseController(r.ResponseWriter).SetWriteDeadline(time.Now().Add(60 * time.Second))
	if r.status == 0 {
		r.status = s
	}
	r.ResponseWriter.WriteHeader(s)
}
func (r *resposta) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = 200
	}
	n, err := r.ResponseWriter.Write(b)
	r.bytes += int64(n)
	return n, err
}
func (r *resposta) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (s *Servidor) ServeHTTP(w0 http.ResponseWriter, r *http.Request) {
	ini := time.Now()
	id := hexAleatorio(8)
	w := &resposta{ResponseWriter: w0}
	rc := http.NewResponseController(w)
	// Um prazo que sobrou do pedido anterior, na mesma conexão, não pode valer aqui.
	rc.SetWriteDeadline(time.Now().Add(60 * time.Second))
	if len(r.TransferEncoding) > 0 {
		// Impede que um segundo pedido venha contrabandeado depois do corpo.
		w.Header().Set("Connection", "close")
	}
	// Se o corpo não foi lido até o fim, o Go ainda tenta descartá-lo; sem
	// prazo, quem nunca termina de enviar prenderia a conexão para sempre.
	corpo := &fimCorpo{r: r.Body}
	defer func() {
		if r.ContentLength != 0 && !corpo.fim {
			rc.SetReadDeadline(time.Now().Add(5 * time.Second))
		}
	}()
	r.Body = struct {
		io.Reader
		io.Closer
	}{&corpoComPrazo{corpo, rc}, r.Body}
	w.Header().Set("Server", "Paiol")
	w.Header().Set("X-Amz-Request-Id", id)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.URL.Path == "/_paiol/saude" {
		ok, tem := s.saude.pegar("")
		if !tem {
			ok = s.c.saudavel(r.Context())
			s.saude.por("", ok)
		}
		if !ok {
			w.WriteHeader(503)
			io.WriteString(w, "indisponivel\n")
			return
		}
		io.WriteString(w, "ok\n")
		return
	}
	quem := "-"
	defer func() {
		if p := recover(); p != nil && p != http.ErrAbortHandler {
			slog.Error("falha inesperada", "pedido", id, "erro", p, "pilha", string(debug.Stack()))
			if w.status == 0 {
				s.falhar(w, r, id, eInterno)
			}
		} else if p != nil {
			slog.Warn("resposta interrompida", "pedido", id, "caminho", r.URL.Path)
			panic(p)
		}
		slog.Info("pedido", "id", id, "metodo", r.Method, "caminho", r.URL.Path, "status", w.status, "bytes", w.bytes, "ms", time.Since(ini).Milliseconds(), "quem", quem, "ip", r.RemoteAddr)
	}()
	select {
	case s.vagas <- struct{}{}:
		defer func() { <-s.vagas }()
	default:
		s.falhar(w, r, id, eOcupado)
		return
	}
	if err := s.atender(w, r, &quem); err != nil {
		s.falhar(w, r, id, err)
	}
}

func (s *Servidor) falhar(w *resposta, r *http.Request, id string, err error) {
	if w.status != 0 {
		// Já começou a responder: derruba a conexão para o cliente saber
		// que o arquivo veio incompleto.
		panic(http.ErrAbortHandler)
	}
	e := paraErro(err)
	h := w.Header()
	for _, k := range []string{"Content-Length", "Etag", "Last-Modified", "Content-Encoding", "Cache-Control", "Content-Disposition", "Accept-Ranges"} {
		if k != "Last-Modified" || e != eMarcador {
			h.Del(k)
		}
	}
	if r.Method == "HEAD" {
		w.WriteHeader(e.Status)
		return
	}
	escreverXML(w, e.Status, xmlErro{Code: e.Cod, Message: e.Msg, Resource: r.URL.Path, Request: id})
}

func escreverXML(w http.ResponseWriter, status int, v any) error {
	b, err := xml.Marshal(v)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(b)))
	w.WriteHeader(status)
	io.WriteString(w, xml.Header)
	w.Write(b)
	return nil
}

var reBalde = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
var reIP = regexp.MustCompile(`^\d+\.\d+\.\d+\.\d+$`)

func nomeBaldeOK(b string) bool {
	return reBalde.MatchString(b) && !strings.Contains(b, "..") && !reIP.MatchString(b)
}

func (s *Servidor) separar(r *http.Request) (balde, chave string) {
	p := strings.TrimPrefix(r.URL.Path, "/")
	if d := s.cfg.Dominio; d != "" {
		h := strings.ToLower(r.Host)
		if i := strings.LastIndexByte(h, ':'); i > 0 {
			h = h[:i]
		}
		if b, ok := strings.CutSuffix(h, "."+d); ok {
			return b, p
		}
	}
	balde, chave, _ = strings.Cut(p, "/")
	return
}

// Parâmetros que mudam o sentido do pedido. Os que não atendemos são
// recusados: ignorá-los faria, por exemplo, "PUT objeto?acl" sobrescrever o
// arquivo com o XML da ACL.
var subrecursos = strings.Fields("accelerate acl analytics attributes cors delete encryption intelligent-tiering inventory legal-hold lifecycle location logging metrics notification object-lock ownershipControls partNumber policy policyStatus publicAccessBlock replication requestPayment restore retention select tagging torrent uploadId uploads versionId versioning versions website session renameObject metadataTable")

func (s *Servidor) atender(w *resposta, r *http.Request, nome *string) error {
	balde, chave := s.separar(r)
	ctx := r.Context()
	if r.Method == "OPTIONS" {
		return s.preflight(w, r, balde)
	}
	quem, as, err := s.autenticar(r)
	if err != nil {
		return err
	}
	*nome = quem.ID
	if quem.Anon {
		select {
		case s.anonimos <- struct{}{}:
			defer func() { <-s.anonimos }()
		default:
			return eOcupado
		}
	}
	if balde == "_paiol" {
		if !quem.Admin || chave != "admin" || r.Method != "POST" || !(s.cfg.AdminRemoto || daPropriaMaquina(r)) {
			return eAcesso
		}
		return s.admin(w, r, as)
	}
	q := r.URL.Query()
	sub := map[string]bool{}
	for _, x := range subrecursos {
		if q.Has(x) {
			sub[x] = true
		}
	}
	so := func(xs ...string) bool {
		if len(sub) != len(xs) {
			return false
		}
		for _, x := range xs {
			if !sub[x] {
				return false
			}
		}
		return true
	}
	if balde == "" {
		if chave != "" {
			return eNomeBalde
		}
		if quem.Anon {
			return eAcesso
		}
		if r.Method != "GET" {
			return eMetodo
		}
		return s.listarBaldes(w, r, quem)
	}
	if !nomeBaldeOK(balde) {
		return eNomeBalde
	}

	leitura := r.Method == "GET" || r.Method == "HEAD"
	if chave == "" && r.Method == "PUT" && so() {
		if !quem.Admin {
			return eAcesso
		}
		return s.criarBalde(w, r, balde, as)
	}
	// A permissão vem antes da existência, para não revelar nomes de baldes.
	if !quem.Anon && !(leitura && quem.podeLer(balde)) && !quem.podeEscrever(balde) {
		return eAcesso
	}
	bd, err := s.balde(ctx, balde)
	if quem.Anon && (err != nil || !bd.Publico || !leitura || chave == "" || !so()) {
		if err != nil && !errors.Is(err, eSemBalde) {
			return err
		}
		return eAcesso
	}
	if err != nil {
		return err
	}
	s.cabecalhosCors(w, r, bd)

	if chave == "" {
		switch {
		case r.Method == "HEAD" && so():
			w.Header().Set("X-Amz-Bucket-Region", s.cfg.Regiao)
			w.WriteHeader(200)
			return nil
		case r.Method == "GET":
			return s.baldeGET(w, r, balde, bd, so)
		case r.Method == "POST" && so("delete"):
			return s.apagarVarios(w, r, balde, quem, as)
		case !quem.Admin:
			return eAcesso
		case r.Method == "DELETE" && so():
			return s.apagarBalde(w, r, balde)
		case r.Method == "PUT" && so("versioning"):
			return s.gravarVersionamento(w, r, balde, as)
		case r.Method == "PUT" && so("object-lock"):
			return s.gravarTravaBalde(w, r, balde, as)
		case r.Method == "PUT" && so("tagging"):
			return s.gravarEtiquetasBalde(w, r, balde, as)
		case r.Method == "DELETE" && so("tagging"):
			return s.mudarBalde(ctx, balde, func(b *Balde) { b.Etiq = nil }, w, 204)
		case r.Method == "PUT" && so("cors"):
			return s.gravarCors(w, r, balde, as)
		case r.Method == "DELETE" && so("cors"):
			return s.mudarBalde(ctx, balde, func(b *Balde) { b.Cors = nil }, w, 204)
		}
		return eNaoImplementado
	}
	if !nomeObjetoOK(chave) {
		return eNomeObjeto
	}
	switch {
	case leitura && (so() || so("versionId") || (so("partNumber") || so("partNumber", "versionId")) && q.Get("partNumber") == "1"):
		return s.baixar(w, r, balde, chave, bd, quem)
	case (r.Method == "GET" || r.Method == "PUT" || r.Method == "DELETE") && (so("tagging") || so("tagging", "versionId")):
		return s.etiquetasObjeto(w, r, balde, chave, bd, as)
	case (r.Method == "GET" || r.Method == "PUT") && (so("retention") || so("retention", "versionId") || so("legal-hold") || so("legal-hold", "versionId")):
		return s.travaObjeto(w, r, balde, chave, bd, quem, as)
	case r.Method == "GET" && so("uploadId"):
		return s.listarPartes(w, r, balde, chave)
	case r.Method == "PUT" && so():
		if r.Header.Get("X-Amz-Copy-Source") != "" {
			return s.copiar(w, r, balde, chave, quem)
		}
		return s.enviar(w, r, balde, chave, as)
	case r.Method == "PUT" && so("partNumber", "uploadId"):
		return s.enviarParte(w, r, balde, chave, quem, as)
	case r.Method == "POST" && so("uploads"):
		return s.iniciarEnvio(w, r, balde, chave)
	case r.Method == "POST" && so("uploadId"):
		return s.concluirEnvio(w, r, balde, chave, as)
	case r.Method == "DELETE" && so("uploadId"):
		return s.cancelarEnvio(w, r, balde, chave)
	case r.Method == "DELETE" && (so() || so("versionId")):
		return s.apagarUm(w, r, balde, chave, quem)
	}
	return eNaoImplementado
}

func nomeObjetoOK(k string) bool {
	return k != "" && len(k) <= 1024 && utf8.ValidString(k) && !strings.Contains(k, "\x00")
}

// ---------- baldes ----------

func (s *Servidor) balde(ctx context.Context, nome string) (*Balde, error) {
	if b, ok := s.baldes.pegar(nome); ok {
		return b, nil
	}
	// O prazo conta do início da leitura: gravarVersionamento espera que, passado
	// ele, ninguém mais use a configuração antiga.
	ini := time.Now()
	b, err := s.lerBalde(ctx, nome)
	// Balde que está saindo não é lembrado: se ele for recriado, ninguém usa a
	// trava nem o versionamento do que saiu.
	if err == nil && b.Saindo == "" {
		s.baldes.porDesde(nome, b, ini)
	}
	return b, err
}

func (s *Servidor) lerBalde(ctx context.Context, nome string) (*Balde, error) {
	m, err := s.c.ler(ctx, bBaldes, nome)
	if errors.Is(err, errNaoExiste) {
		return nil, eSemBalde
	} else if err != nil {
		return nil, err
	}
	b := &Balde{}
	if err := json.Unmarshal(m.Dados, b); err != nil {
		return nil, err
	}
	return b, nil
}

func (s *Servidor) criarBaldeNome(ctx context.Context, nome string) error {
	return s.criarBaldeCom(ctx, nome, Balde{})
}

func (s *Servidor) criarBaldeCom(ctx context.Context, nome string, b Balde) error {
	if !nomeBaldeOK(nome) {
		return eNomeBalde
	}
	return s.c.mudarRegistro(ctx, bBaldes, nome, func(m *Meta) (*Meta, error) {
		if m != nil {
			return nil, eBaldeExiste
		}
		b.Criado = time.Now().UnixMilli()
		d, err := json.Marshal(b)
		return &Meta{Dados: d}, err
	})
}

func (s *Servidor) criarBalde(w http.ResponseWriter, r *http.Request, nome string, as *ctxAssin) error {
	if _, err := lerPequeno(r, as, 64<<10); err != nil {
		return err
	}
	var b Balde
	if v := r.Header.Get("X-Amz-Bucket-Object-Lock-Enabled"); strings.EqualFold(v, "true") {
		if err := s.todosTravam(r.Context()); err != nil {
			return err
		}
		b.Versoes, b.Trava = versAtivo, &RegraTrava{}
	} else if v != "" && !strings.EqualFold(v, "false") {
		return eArgumento
	}
	if a := r.Header.Get("X-Amz-Acl"); a != "" && a != "private" {
		return eNaoImplementado
	}
	if err := s.criarBaldeCom(r.Context(), nome, b); err != nil {
		return err
	}
	if b.Trava != nil {
		s.baldes.tirar(nome)
		s.esperarBalde() // outro servidor pode se lembrar de um balde removido com este nome
	}
	w.Header().Set("Location", "/"+nome)
	w.WriteHeader(200)
	return nil
}

// mudarBalde muda a configuração de um balde. f pode ser chamada mais de uma
// vez, se outra mudança chegar junto: não deve ter efeito fora do balde recebido.
func (s *Servidor) mudarBalde(ctx context.Context, nome string, f func(*Balde), w http.ResponseWriter, status int) error {
	err := s.mudarBaldeSe(ctx, nome, func(b *Balde) error { f(b); return nil })
	if err == nil && w != nil {
		w.WriteHeader(status)
	}
	return err
}

// mudarBaldeSe é mudarBalde em que f pode recusar a mudança, vendo o balde atual.
func (s *Servidor) mudarBaldeSe(ctx context.Context, nome string, f func(*Balde) error) error {
	err := s.c.mudarRegistro(ctx, bBaldes, nome, func(m *Meta) (*Meta, error) {
		if m == nil {
			return nil, eSemBalde
		}
		var b Balde
		if err := json.Unmarshal(m.Dados, &b); err != nil {
			return nil, err
		}
		if err := f(&b); err != nil {
			return nil, err
		}
		d, err := json.Marshal(b)
		return &Meta{Dados: d}, err
	})
	s.baldes.tirar(nome)
	return err
}

// segurarBalde é chamada depois de um objeto entrar no balde. Em balde com
// trava, pergunta sempre aos servidores; nos outros, o que este lembra do balde
// basta, porque a remoção espera todos verem a marca antes de conferir a lista.
func (s *Servidor) segurarBalde(ctx context.Context, nome string) error {
	b, err := s.balde(ctx, nome)
	if err != nil || b.Trava == nil && b.Saindo == "" {
		return err
	}
	if b, err = s.lerBalde(ctx, nome); err != nil || b.Saindo == "" {
		return err
	}
	return s.mudarBaldeSe(ctx, nome, func(b *Balde) error { b.Saindo = ""; return nil })
}

// removerBalde remove um balde vazio, sem perder um objeto que esteja chegando.
func (s *Servidor) removerBalde(ctx context.Context, nome string) error {
	ctx = context.WithoutCancel(ctx)
	s.baldes.tirar(nome)
	if _, err := s.balde(ctx, nome); err != nil {
		return err
	}
	marca := ""
	if s.c.unico() {
		s.c.saida.Lock()
		defer s.c.saida.Unlock()
	} else {
		if err := s.baldeVazio(ctx, nome); err != nil { // sem marcar nem esperar à toa
			return err
		}
		marca = hexAleatorio(8)
		if err := s.mudarBaldeSe(ctx, nome, func(b *Balde) error { b.Saindo = marca; return nil }); err != nil {
			return err
		}
		s.esperarBalde()
	}
	if err := s.baldeVazio(ctx, nome); err != nil {
		return err
	}
	s.c.limparTravas(ctx, nome)
	err := s.c.mudarRegistro(ctx, bBaldes, nome, func(m *Meta) (*Meta, error) {
		if m == nil {
			return nil, eSemBalde
		}
		var b Balde
		if err := json.Unmarshal(m.Dados, &b); err != nil {
			return nil, err
		}
		if marca != "" && b.Saindo == "" {
			return nil, eBaldeCheio // chegou um objeto
		} else if marca != "" && b.Saindo != marca {
			return nil, &Erro{"OperationAborted", "Outra remoção deste balde está em andamento.", 409}
		}
		return &Meta{Del: true}, nil
	})
	s.baldes.tirar(nome)
	return err
}

func (s *Servidor) baldeVazio(ctx context.Context, nome string) error {
	vazio := true
	achou := func(*Meta) (string, bool) { vazio = false; return "", true }
	if err := s.c.listar(ctx, nome, "", "", achou); err != nil {
		return err
	}
	if err := s.c.listar(ctx, bVersoes, nome+"\x00", "", achou); err != nil { // versões antigas e marcadores contam
		return err
	}
	if !vazio {
		return eBaldeCheio
	}
	return nil
}

func (s *Servidor) apagarBalde(w http.ResponseWriter, r *http.Request, nome string) error {
	if err := s.removerBalde(r.Context(), nome); err != nil {
		return err
	}
	w.WriteHeader(204)
	return nil
}

type xmlDono struct{ ID, DisplayName string }

var donoPadrao = xmlDono{"paiol", "paiol"}

func (s *Servidor) listarBaldes(w http.ResponseWriter, r *http.Request, quem *Quem) error {
	type xb struct{ Name, CreationDate string }
	var res struct {
		XMLName xml.Name `xml:"ListAllMyBucketsResult"`
		X       string   `xml:"xmlns,attr"`
		Owner   xmlDono
		Buckets []xb `xml:"Buckets>Bucket"`
	}
	res.X, res.Owner = xmlnsS3, donoPadrao
	err := s.c.listar(r.Context(), bBaldes, "", "", func(m *Meta) (string, bool) {
		var b Balde
		if quem.podeLer(m.K) && json.Unmarshal(m.Dados, &b) == nil {
			res.Buckets = append(res.Buckets, xb{m.K, time.UnixMilli(b.Criado).UTC().Format(dataISO)})
		}
		return "", false
	})
	if err != nil {
		return err
	}
	return escreverXML(w, 200, res)
}

func (s *Servidor) baldeGET(w http.ResponseWriter, r *http.Request, nome string, bd *Balde, so func(...string) bool) error {
	switch {
	case so():
		return s.listarObjetos(w, r, nome)
	case so("location"):
		reg := s.cfg.Regiao
		if reg == "us-east-1" {
			reg = ""
		}
		return escreverXML(w, 200, struct {
			XMLName xml.Name `xml:"LocationConstraint"`
			X       string   `xml:"xmlns,attr"`
			V       string   `xml:",chardata"`
		}{X: xmlnsS3, V: reg})
	case so("versioning"):
		return escreverXML(w, 200, xmlVersionamento{X: xmlnsS3, Status: bd.Versoes})
	case so("versions"):
		return s.listarVersoes(w, r, nome)
	case so("uploads"):
		return s.listarEnvios(w, r, nome)
	case so("cors"):
		if len(bd.Cors) == 0 {
			return &Erro{"NoSuchCORSConfiguration", "Não há regra de CORS.", 404}
		}
		return escreverXML(w, 200, xmlCors{Regras: bd.Cors})
	case so("policy"):
		return &Erro{"NoSuchBucketPolicy", "Não há política.", 404}
	case so("lifecycle"):
		return &Erro{"NoSuchLifecycleConfiguration", "Não há regra de ciclo de vida.", 404}
	case so("tagging"):
		if len(bd.Etiq) == 0 {
			return &Erro{"NoSuchTagSet", "Não há etiquetas.", 404}
		}
		return escreverEtiquetas(w, bd.Etiq)
	case so("object-lock"):
		return lerTravaBalde(w, bd)
	}
	return eNaoImplementado
}

// depoisDoPrefixo devolve a menor chave maior que qualquer uma com o prefixo.
func depoisDoPrefixo(p string) string {
	b := []byte(p)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return "\xff\xff\xff\xff\xff"
}

// opcoesLista lê max-keys e encoding-type, comuns às listagens.
func opcoesLista(q url.Values) (lim int, cod func(string) string, err error) {
	lim = 1000
	if v := q.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return 0, nil, eArgumento
		}
		lim = min(n, 1000)
	}
	switch q.Get("encoding-type") {
	case "":
		return lim, func(x string) string { return x }, nil
	case "url":
		return lim, func(x string) string { return codURI(x, false) }, nil
	}
	return 0, nil, eArgumento
}

func (s *Servidor) listarObjetos(w http.ResponseWriter, r *http.Request, nome string) error {
	q := r.URL.Query()
	v2 := q.Get("list-type") == "2"
	prefixo, delim := q.Get("prefix"), q.Get("delimiter")
	max, cod, err := opcoesLista(q)
	if err != nil {
		return err
	}
	depois := q.Get("marker")
	if v2 {
		depois = q.Get("start-after")
		if t := q.Get("continuation-token"); t != "" {
			b, err := base64.URLEncoding.DecodeString(t)
			if err != nil {
				return eArgumento
			}
			depois = string(b)
		}
	}
	desde := ""
	if depois != "" {
		desde = depois + "\x00"
		// Continuar depois de uma "pasta" pula tudo o que há nela.
		if delim != "" && strings.HasPrefix(depois, prefixo) {
			if i := strings.Index(depois[len(prefixo):], delim); i >= 0 {
				if p := depois[:len(prefixo)+i+len(delim)]; !v2 || p == depois {
					desde = depoisDoPrefixo(p)
				}
			}
		}
	}
	type xo struct {
		Key, LastModified, ETag string
		Size                    int64
		StorageClass            string
		Owner                   *xmlDono `xml:",omitempty"`
	}
	type xp struct{ Prefix string }
	var res struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		X                     string   `xml:"xmlns,attr"`
		Name, Prefix          string
		Delimiter             string  `xml:",omitempty"`
		Marker                *string `xml:",omitempty"`
		NextMarker            string  `xml:",omitempty"`
		StartAfter            string  `xml:",omitempty"`
		ContinuationToken     string  `xml:",omitempty"`
		NextContinuationToken string  `xml:",omitempty"`
		KeyCount              *int    `xml:",omitempty"`
		MaxKeys               int
		EncodingType          string `xml:",omitempty"`
		IsTruncated           bool
		Contents              []xo
		CommonPrefixes        []xp
	}
	res.X, res.Name, res.Prefix, res.Delimiter, res.MaxKeys, res.EncodingType = xmlnsS3, nome, cod(prefixo), cod(delim), max, q.Get("encoding-type")
	n, ultimo := 0, ""
	if max > 0 {
		err := s.c.listar(r.Context(), nome, prefixo, desde, func(m *Meta) (string, bool) {
			if n == max {
				res.IsTruncated = true
				return "", true
			}
			n++
			if delim != "" {
				if i := strings.Index(m.K[len(prefixo):], delim); i >= 0 {
					p := m.K[:len(prefixo)+i+len(delim)]
					res.CommonPrefixes = append(res.CommonPrefixes, xp{cod(p)})
					ultimo = p
					return depoisDoPrefixo(p), false
				}
			}
			o := xo{Key: cod(m.K), LastModified: m.hora().Format(dataISO), ETag: `"` + m.ETag + `"`, Size: m.Tam, StorageClass: "STANDARD"}
			if !v2 || q.Get("fetch-owner") == "true" {
				o.Owner = &donoPadrao
			}
			res.Contents = append(res.Contents, o)
			ultimo = m.K
			return "", false
		})
		if err != nil {
			return err
		}
	}
	if v2 {
		res.KeyCount, res.StartAfter, res.ContinuationToken = &n, cod(q.Get("start-after")), q.Get("continuation-token")
		if res.IsTruncated {
			res.NextContinuationToken = base64.URLEncoding.EncodeToString([]byte(ultimo))
		}
	} else {
		mk := cod(depois)
		res.Marker = &mk
		if res.IsTruncated {
			res.NextMarker = cod(ultimo)
		}
	}
	return escreverXML(w, 200, res)
}

func (s *Servidor) apagarVarios(w http.ResponseWriter, r *http.Request, balde string, quem *Quem, as *ctxAssin) error {
	corpo, err := lerPequeno(r, as, 4<<20)
	if err != nil {
		return err
	}
	var p struct {
		XMLName xml.Name `xml:"Delete"`
		Quiet   bool
		Object  []struct{ Key, VersionId string }
	}
	if xml.Unmarshal(corpo, &p) != nil || len(p.Object) == 0 || len(p.Object) > 1000 {
		return eXML
	}
	type xk struct {
		Key                   string
		VersionId             string `xml:",omitempty"`
		DeleteMarker          bool   `xml:",omitempty"`
		DeleteMarkerVersionId string `xml:",omitempty"`
	}
	type xe struct {
		Key           string
		VersionId     string `xml:",omitempty"`
		Code, Message string
	}
	var res struct {
		XMLName xml.Name `xml:"DeleteResult"`
		X       string   `xml:"xmlns,attr"`
		Deleted []xk
		Error   []xe
	}
	res.X = xmlnsS3
	fura := furaGovernanca(r, quem)
	erros := make([]error, len(p.Object))
	feitos := make([]*Meta, len(p.Object))
	// Versões da mesma chave vão uma depois da outra, da mais velha à mais
	// nova: apagar a vigente por último evita trazer de volta, a cada vez, uma
	// versão que também vai sair.
	porChave := map[string][]int{}
	for i, o := range p.Object {
		porChave[o.Key] = append(porChave[o.Key], i)
	}
	for _, is := range porChave {
		sort.SliceStable(is, func(i, j int) bool {
			a, b := p.Object[is[i]].VersionId, p.Object[is[j]].VersionId
			return a == "" && b != "" || a != "" && b != "" && a > b // as mais novas têm o id menor
		})
	}
	return demorado(w, &Meta{}, func() (any, error) {
		vagas := make(chan struct{}, 16)
		for chave, is := range porChave {
			vagas <- struct{}{}
			go func() {
				defer func() { <-vagas }()
				for _, i := range is {
					vid := p.Object[i].VersionId
					if !nomeObjetoOK(chave) {
						erros[i] = eNomeObjeto
					} else if vid != "" && !reVid.MatchString(vid) {
						erros[i] = eSemVersao
					} else {
						feitos[i], erros[i] = s.apagarObjeto(r.Context(), balde, chave, vid, fura)
					}
				}
			}()
		}
		for range cap(vagas) {
			vagas <- struct{}{}
		}
		for i, o := range p.Object {
			if erros[i] != nil {
				e := paraErro(erros[i])
				res.Error = append(res.Error, xe{o.Key, o.VersionId, e.Cod, e.Msg})
			} else if !p.Quiet {
				d := xk{Key: o.Key, VersionId: o.VersionId}
				if m := feitos[i]; m != nil && m.Marca {
					d.DeleteMarker, d.DeleteMarkerVersionId = true, m.versaoS3()
				}
				res.Deleted = append(res.Deleted, d)
			}
		}
		return res, nil
	})
}

// ---------- CORS ----------

func (s *Servidor) gravarCors(w http.ResponseWriter, r *http.Request, nome string, as *ctxAssin) error {
	b, err := lerPequeno(r, as, 64<<10)
	if err != nil {
		return err
	}
	var x xmlCors
	if xml.Unmarshal(b, &x) != nil || len(x.Regras) == 0 || len(x.Regras) > 100 {
		return eXML
	}
	for _, g := range x.Regras {
		if len(g.Origens) == 0 || len(g.Metodos) == 0 {
			return eXML
		}
	}
	return s.mudarBalde(r.Context(), nome, func(b *Balde) { b.Cors = x.Regras }, w, 200)
}

func curinga(p, v string) bool {
	a, b, ok := strings.Cut(p, "*")
	if !ok {
		return p == v
	}
	return len(v) >= len(a)+len(b) && strings.HasPrefix(v, a) && strings.HasSuffix(v, b)
}

func acharCors(bd *Balde, origem, metodo string, cabecs []string) *RegraCors {
	for i, g := range bd.Cors {
		okO, okM := false, false
		for _, o := range g.Origens {
			okO = okO || curinga(o, origem)
		}
		for _, m := range g.Metodos {
			okM = okM || m == metodo
		}
		okH := true
		for _, h := range cabecs {
			um := false
			for _, p := range g.Cabecs {
				um = um || curinga(strings.ToLower(p), h)
			}
			okH = okH && um
		}
		if okO && okM && okH {
			return &bd.Cors[i]
		}
	}
	return nil
}

func (s *Servidor) cabecalhosCors(w http.ResponseWriter, r *http.Request, bd *Balde) {
	o := r.Header.Get("Origin")
	if o == "" || len(bd.Cors) == 0 {
		return
	}
	w.Header().Add("Vary", "Origin")
	if g := acharCors(bd, o, r.Method, nil); g != nil {
		w.Header().Set("Access-Control-Allow-Origin", o)
		if len(g.Expoe) > 0 {
			w.Header().Set("Access-Control-Expose-Headers", strings.Join(g.Expoe, ", "))
		}
	}
}

func (s *Servidor) preflight(w http.ResponseWriter, r *http.Request, nome string) error {
	o, m := r.Header.Get("Origin"), r.Header.Get("Access-Control-Request-Method")
	if o == "" || m == "" || !nomeBaldeOK(nome) {
		return ePedido
	}
	bd, err := s.balde(r.Context(), nome)
	if err != nil {
		return eAcesso
	}
	var hs []string
	for _, h := range strings.Split(r.Header.Get("Access-Control-Request-Headers"), ",") {
		if h = strings.ToLower(strings.TrimSpace(h)); h != "" {
			hs = append(hs, h)
		}
	}
	g := acharCors(bd, o, m, hs)
	if g == nil {
		return eAcesso
	}
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", o)
	h.Set("Access-Control-Allow-Methods", strings.Join(g.Metodos, ", "))
	if len(hs) > 0 {
		h.Set("Access-Control-Allow-Headers", strings.Join(hs, ", "))
	}
	if g.Idade > 0 {
		h.Set("Access-Control-Max-Age", strconv.Itoa(g.Idade))
	}
	h.Add("Vary", "Origin, Access-Control-Request-Method, Access-Control-Request-Headers")
	w.WriteHeader(200)
	return nil
}

// ---------- objetos ----------

func lerPequeno(r *http.Request, as *ctxAssin, lim int64) ([]byte, error) {
	c, err := novoCorpo(r, as)
	if err != nil {
		return nil, err
	}
	b, err := io.ReadAll(io.LimitReader(c, lim+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > lim {
		return nil, eGrande
	}
	return b, nil
}

var guardar = []string{"Cache-Control", "Content-Disposition", "Content-Encoding", "Content-Language", "Expires"}

// lerCabecalhos recolhe o tipo e os metadados, e recusa às claras os pedidos
// de recursos que não existem aqui (em vez de fingir que atendeu).
func lerCabecalhos(r *http.Request, m *Meta) error {
	if err := recusarNaoSuportados(r); err != nil {
		return err
	}
	m.Tipo = r.Header.Get("Content-Type")
	if m.Tipo == "" {
		m.Tipo = "binary/octet-stream"
	}
	m.H = map[string]string{}
	tam := 0
	for _, k := range guardar {
		v := strings.Join(r.Header.Values(k), ",")
		if k == "Content-Encoding" {
			var fica []string
			for _, p := range strings.Split(v, ",") {
				if p = strings.TrimSpace(p); p != "" && p != "aws-chunked" {
					fica = append(fica, p)
				}
			}
			v = strings.Join(fica, ",")
		}
		if v != "" {
			m.H[k] = v
		}
	}
	for k, v := range r.Header {
		if strings.HasPrefix(k, "X-Amz-Meta-") {
			m.H[k] = strings.Join(v, ",")
		}
	}
	for k, v := range m.H {
		tam += len(k) + len(v)
	}
	if tam > 16<<10 {
		return &Erro{"MetadataTooLarge", "Metadados grandes demais.", 400}
	}
	if err := travaNoRegistro(r, m); err != nil {
		return err
	}
	var err error
	m.Etiq, err = etiquetasDoPedido(r)
	return err
}

func recusarNaoSuportados(r *http.Request) error {
	h := r.Header
	for k := range h {
		if strings.HasPrefix(k, "X-Amz-Server-Side-Encryption-Customer") || strings.HasPrefix(k, "X-Amz-Grant-") || k == "X-Amz-Website-Redirect-Location" {
			return eNaoImplementado
		}
	}
	if v := h.Get("X-Amz-Server-Side-Encryption"); v != "" && v != "AES256" {
		return eNaoImplementado
	}
	if v := h.Get("X-Amz-Acl"); v != "" && v != "private" && v != "bucket-owner-full-control" {
		return &Erro{"NotImplemented", "ACL por objeto não existe aqui. Para deixar um balde público: paiol balde publico NOME", 501}
	}
	return nil
}

func casa(lista, etag string) bool {
	for _, p := range strings.Split(lista, ",") {
		p = strings.TrimPrefix(strings.TrimSpace(p), "W/")
		if p == "*" || strings.Trim(p, `"`) == etag {
			return true
		}
	}
	return false
}

// condicaoEscrita trata If-None-Match/If-Match em gravações. Só é garantida
// com um servidor; em cluster é recusada, pois não haveria como garantir.
func (s *Servidor) condicaoEscrita(r *http.Request) (func(*Meta) error, error) {
	im, inm := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
	if im == "" && inm == "" {
		return nil, nil
	}
	if !s.c.unico() {
		return nil, eNaoImplementado
	}
	if inm != "" && inm != "*" {
		return nil, eNaoImplementado
	}
	return func(m *Meta) error {
		if inm != "" && m != nil {
			return eCondicao
		}
		if im != "" && m == nil {
			return eSemObjeto
		}
		if im != "" && !casa(im, m.ETag) {
			return eCondicao
		}
		return nil
	}, nil
}

func (s *Servidor) enviar(w http.ResponseWriter, r *http.Request, balde, chave string, as *ctxAssin) error {
	m := &Meta{B: balde, K: chave}
	if err := lerCabecalhos(r, m); err != nil {
		return err
	}
	if len(m.Dados) > 0 {
		if err := s.conferirTravaPedida(r.Context(), m); err != nil {
			return err
		}
		if err := exigirSoma(r); err != nil {
			return err
		}
	}
	cond, err := s.condicaoEscrita(r)
	if err != nil {
		return err
	}
	c, err := novoCorpo(r, as)
	if err != nil {
		return err
	}
	if c.Tam < 0 {
		return eSemTamanho
	}
	if c.Tam > maxPut {
		return eGrande
	}
	if c.soma != nil {
		m.Soma = map[string]string{}
	}
	if err := s.c.gravar(r.Context(), m, &comSoma{c, m}, c.Tam, cond); err != nil {
		return err
	}
	w.Header().Set("ETag", `"`+m.ETag+`"`)
	w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	porVersao(w, m)
	porSoma(w, m)
	w.WriteHeader(200)
	return nil
}

// comSoma anota no registro o checksum já conferido, antes da publicação.
type comSoma struct {
	*Corpo
	m *Meta
}

func (c *comSoma) Read(p []byte) (int, error) {
	n, err := c.Corpo.Read(p)
	if err == io.EOF && c.SomaB64 != "" {
		c.m.Soma[c.algo] = c.SomaB64
	}
	return n, err
}

func porSoma(w http.ResponseWriter, m *Meta) {
	for a, v := range m.Soma {
		w.Header().Set("X-Amz-Checksum-"+a, v)
		w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
	}
}

func lerFaixa(h string, tam int64) (de, ate int64, tem bool, err error) {
	v, ok := strings.CutPrefix(h, "bytes=")
	if !ok || strings.Contains(v, ",") {
		return 0, tam - 1, false, nil
	}
	a, b, ok := strings.Cut(strings.TrimSpace(v), "-")
	if !ok {
		return 0, tam - 1, false, nil
	}
	if a == "" {
		n, e := strconv.ParseInt(b, 10, 64)
		if e != nil {
			return 0, tam - 1, false, nil
		}
		if n <= 0 || tam == 0 {
			return 0, 0, false, eFaixa
		}
		return max(tam-n, 0), tam - 1, true, nil
	}
	de, e1 := strconv.ParseInt(a, 10, 64)
	ate = tam - 1
	if b != "" {
		x, e2 := strconv.ParseInt(b, 10, 64)
		if e2 != nil || x < de {
			return 0, tam - 1, false, nil
		}
		ate = min(x, tam-1)
	}
	if e1 != nil || de < 0 {
		return 0, tam - 1, false, nil
	}
	if de >= tam {
		return 0, 0, false, eFaixa
	}
	return de, ate, true, nil
}

func (s *Servidor) baixar(w http.ResponseWriter, r *http.Request, balde, chave string, bd *Balde, quem *Quem) error {
	ctx := r.Context()
	q := r.URL.Query()
	vid, err := versaoPedida(q)
	if err != nil {
		return err
	}
	for tentativa := 0; ; tentativa++ {
		m, err := s.lerObjeto(ctx, balde, chave, vid)
		if err != nil {
			if quem.Anon && errors.Is(err, eSemObjeto) {
				return eAcesso
			}
			if m != nil {
				porVersao(w, m)
			}
			if errors.Is(err, eMarcador) {
				w.Header().Set("Allow", "DELETE")
				w.Header().Set("Last-Modified", m.hora().Format(http.TimeFormat))
			}
			return err
		}
		h := w.Header()
		if m.Vid != "" || vid != "" || bd.Versoes != "" {
			h.Set("X-Amz-Version-Id", m.versaoS3())
		}
		h.Set("ETag", `"`+m.ETag+`"`)
		h.Set("Last-Modified", m.hora().Format(http.TimeFormat))
		if v, ok := m.H["Cache-Control"]; ok {
			h.Set("Cache-Control", v)
		}
		im, inm := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
		seg := m.hora().Truncate(time.Second)
		if im != "" {
			if !casa(im, m.ETag) {
				return eCondicao
			}
		} else if t, e := http.ParseTime(r.Header.Get("If-Unmodified-Since")); e == nil && seg.After(t) {
			return eCondicao
		}
		naoMudou := false
		if inm != "" {
			naoMudou = casa(inm, m.ETag)
		} else if t, e := http.ParseTime(r.Header.Get("If-Modified-Since")); e == nil {
			naoMudou = !seg.After(t)
		}
		if naoMudou {
			w.WriteHeader(304)
			return nil
		}
		faixa := r.Header.Get("Range")
		if v := r.Header.Get("If-Range"); v != "" && faixa != "" {
			if t, e := http.ParseTime(v); !(e == nil && t.Equal(seg)) && strings.Trim(v, `"`) != m.ETag {
				faixa = ""
			}
		}
		de, ate, temFaixa, err := lerFaixa(faixa, m.Tam)
		if err != nil {
			h.Set("Content-Range", fmt.Sprintf("bytes */%d", m.Tam))
			return err
		}
		var l *leitor
		if r.Method == "GET" {
			l, err = s.c.abrir(ctx, m, de, ate-de+1)
			if errors.Is(err, errSemBlob) && tentativa < 3 {
				continue // foi sobrescrito entre a consulta e a leitura
			}
			if err != nil {
				return err
			}
			defer l.Close()
		}
		h.Set("Content-Type", m.Tipo)
		for k, v := range m.H {
			// O S3 devolve metadados em minúsculas, e há clientes que contam com isso.
			if strings.HasPrefix(k, "X-Amz-Meta-") {
				k = strings.ToLower(k)
			}
			h[k] = []string{v}
		}
		if !quem.Anon {
			for p, k := range map[string]string{"response-content-type": "Content-Type", "response-content-disposition": "Content-Disposition", "response-cache-control": "Cache-Control", "response-content-encoding": "Content-Encoding", "response-content-language": "Content-Language", "response-expires": "Expires"} {
				if q.Has(p) {
					h.Set(k, q.Get(p))
				}
			}
		}
		if len(m.Etiq) > 0 && !quem.Anon {
			h.Set("X-Amz-Tagging-Count", strconv.Itoa(len(m.Etiq)))
		}
		if !quem.Anon && (bd.Trava != nil || len(m.Dados) > 0) {
			t, err := s.c.travaDe(ctx, m)
			if err != nil {
				return err
			}
			porCabecalhosTrava(w, t)
		}
		h.Set("Accept-Ranges", "bytes")
		h.Set("X-Amz-Server-Side-Encryption", "AES256")
		h.Set("Content-Length", strconv.FormatInt(ate-de+1, 10))
		status := 200
		if temFaixa {
			h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", de, ate, m.Tam))
			status = 206
		} else if strings.EqualFold(r.Header.Get("X-Amz-Checksum-Mode"), "ENABLED") {
			porSoma(w, m)
		}
		w.WriteHeader(status)
		if l == nil {
			return nil
		}
		out := &saidaComPrazo{w: w, rc: http.NewResponseController(w)}
		if _, err := io.CopyBuffer(struct{ io.Writer }{out}, l, make([]byte, tamBloco)); err != nil {
			panic(http.ErrAbortHandler)
		}
		return nil
	}
}

func (s *Servidor) origemCopia(w http.ResponseWriter, r *http.Request, quem *Quem) (*Meta, error) {
	v := r.Header.Get("X-Amz-Copy-Source")
	v, consulta, temQ := strings.Cut(v, "?")
	q, err := url.ParseQuery(consulta)
	if err != nil || temQ && (len(q) != 1 || !q.Has("versionId")) {
		return nil, eArgumento
	}
	vid, err := versaoPedida(q)
	if err != nil {
		return nil, err
	}
	v, err = url.PathUnescape(v)
	if err != nil {
		return nil, eArgumento
	}
	b, k, _ := strings.Cut(strings.TrimPrefix(v, "/"), "/")
	if !nomeBaldeOK(b) || k == "" {
		return nil, eArgumento
	}
	if !quem.podeLer(b) {
		return nil, eAcesso
	}
	if _, err := s.balde(r.Context(), b); err != nil {
		return nil, err
	}
	m, err := s.lerObjeto(r.Context(), b, k, vid)
	if errors.Is(err, eMarcador) {
		return nil, &Erro{"InvalidRequest", "A origem da cópia é um marcador de exclusão.", 400}
	} else if err != nil {
		return nil, err
	}
	if m.Vid != "" || vid != "" {
		w.Header().Set("X-Amz-Copy-Source-Version-Id", m.versaoS3())
	}
	h := r.Header
	seg := m.hora().Truncate(time.Second)
	if c := h.Get("X-Amz-Copy-Source-If-Match"); c != "" && !casa(c, m.ETag) {
		return nil, eCondicao
	}
	if c := h.Get("X-Amz-Copy-Source-If-None-Match"); c != "" && casa(c, m.ETag) {
		return nil, eCondicao
	}
	if t, e := http.ParseTime(h.Get("X-Amz-Copy-Source-If-Unmodified-Since")); e == nil && seg.After(t) {
		return nil, eCondicao
	}
	if t, e := http.ParseTime(h.Get("X-Amz-Copy-Source-If-Modified-Since")); e == nil && !seg.After(t) {
		return nil, eCondicao
	}
	return m, nil
}

// demorado executa f. Se passar de 5 s, responde 200 e manda espaços para a
// conexão não cair, como o S3 faz; um erro depois disso vai no corpo. m é o
// registro que f grava. Se a versão dele já foi reservada, sai no cabeçalho
// mesmo quando a resposta começa antes do fim.
func demorado(w http.ResponseWriter, m *Meta, f func() (any, error)) error {
	reservada := Meta{Vid: m.Vid}
	type res struct {
		v any
		e error
	}
	ch := make(chan res, 1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				ch <- res{nil, fmt.Errorf("%v", p)}
			}
		}()
		v, e := f()
		ch <- res{v, e}
	}()
	rc := http.NewResponseController(w)
	comecou := false
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case r := <-ch:
			if !comecou {
				if r.e != nil {
					return r.e
				}
				porVersao(w, m)
				return escreverXML(w, 200, r.v)
			}
			if r.e != nil {
				e := paraErro(r.e)
				r.v = xmlErro{Code: e.Cod, Message: e.Msg}
			}
			b, _ := xml.Marshal(r.v)
			w.Write(b)
			return nil
		case <-t.C:
			if !comecou {
				porVersao(w, &reservada)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(200)
				io.WriteString(w, xml.Header)
				comecou = true
			}
			rc.SetWriteDeadline(time.Now().Add(60 * time.Second))
			io.WriteString(w, " ")
			rc.Flush()
		}
	}
}

type xmlCopia struct {
	XMLName      xml.Name
	LastModified string
	ETag         string
}

func (s *Servidor) copiar(w http.ResponseWriter, r *http.Request, balde, chave string, quem *Quem) error {
	src, err := s.origemCopia(w, r, quem)
	if err != nil {
		return err
	}
	if src.Tam > maxPut {
		return eGrande
	}
	cond, err := s.condicaoEscrita(r)
	if err != nil {
		return err
	}
	m := &Meta{B: balde, K: chave}
	if r.Header.Get("X-Amz-Metadata-Directive") == "REPLACE" {
		if err := lerCabecalhos(r, m); err != nil {
			return err
		}
	} else {
		if err := recusarNaoSuportados(r); err != nil {
			return err
		}
		// Com versionId, é o jeito de trazer uma versão antiga de volta.
		if src.B == balde && src.K == chave && !strings.Contains(r.Header.Get("X-Amz-Copy-Source"), "?") {
			return &Erro{"InvalidRequest", "Copiar um objeto sobre ele mesmo exige trocar os metadados (REPLACE).", 400}
		}
		// A trava da origem não vem junto: vale a do pedido, ou a padrão do balde.
		if err := travaNoRegistro(r, m); err != nil {
			return err
		}
		m.Tipo, m.H = src.Tipo, src.H
	}
	if err := s.conferirTravaPedida(r.Context(), m); err != nil {
		return err
	}
	if m.Etiq, err = etiquetasDaCopia(r, src); err != nil {
		return err
	}
	m.Soma = src.Soma
	if cond == nil {
		if err := s.c.reservar(r.Context(), m); err != nil {
			return err
		}
	}
	return demorado(w, m, func() (any, error) {
		ctx := context.WithoutCancel(r.Context())
		l, err := s.c.abrir(ctx, src, 0, src.Tam)
		if err != nil {
			return nil, err
		}
		defer l.Close()
		if err := s.c.gravar(ctx, m, l, src.Tam, cond); err != nil {
			return nil, err
		}
		return xmlCopia{xml.Name{Local: "CopyObjectResult"}, m.hora().Format(dataISO), `"` + m.ETag + `"`}, nil
	})
}

// ---------- envio em partes ----------

type Envio struct {
	Meta *Meta `json:"meta"`
	Ini  int64 `json:"ini"`
}

var reEnvio = regexp.MustCompile(`^[0-9a-f]{32}$`)

func chaveEnvio(b, k, id string) string { return b + "/" + k + "/" + id }

func (s *Servidor) envio(ctx context.Context, b, k, id string) (*Envio, error) {
	if !reEnvio.MatchString(id) {
		return nil, eSemEnvio
	}
	m, err := s.c.ler(ctx, bEnvios, chaveEnvio(b, k, id))
	if errors.Is(err, errNaoExiste) {
		return nil, eSemEnvio
	} else if err != nil {
		return nil, err
	}
	e := &Envio{}
	return e, json.Unmarshal(m.Dados, e)
}

func (s *Servidor) iniciarEnvio(w http.ResponseWriter, r *http.Request, balde, chave string) error {
	m := &Meta{B: balde, K: chave}
	if err := lerCabecalhos(r, m); err != nil {
		return err
	}
	if err := s.conferirTravaPedida(r.Context(), m); err != nil {
		return err
	}
	id := hexAleatorio(16)
	if err := s.c.gravarRegistro(r.Context(), bEnvios, chaveEnvio(balde, chave, id), Envio{m, time.Now().UnixMilli()}, nil); err != nil {
		return err
	}
	return escreverXML(w, 200, struct {
		XMLName               xml.Name `xml:"InitiateMultipartUploadResult"`
		X                     string   `xml:"xmlns,attr"`
		Bucket, Key, UploadId string
	}{X: xmlnsS3, Bucket: balde, Key: chave, UploadId: id})
}

func chaveParte(id string, n int) string { return fmt.Sprintf("%s/%05d", id, n) }

func (s *Servidor) enviarParte(w http.ResponseWriter, r *http.Request, balde, chave string, quem *Quem, as *ctxAssin) error {
	id := r.URL.Query().Get("uploadId")
	n, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || n < 1 || n > 10000 {
		return eArgumento
	}
	if err := recusarNaoSuportados(r); err != nil {
		return err
	}
	if t, err := textoEtiquetas(r); err != nil || t != "" {
		return &Erro{"InvalidArgument", "As etiquetas vão no início do envio em partes, não em cada parte.", 400}
	}
	if t, err := travaDoPedido(r); err != nil || t != nil {
		return &Erro{"InvalidArgument", "A trava vai no início do envio em partes, não em cada parte.", 400}
	}
	if _, err := s.envio(r.Context(), balde, chave, id); err != nil {
		return err
	}
	m := &Meta{B: bPartes, K: chaveParte(id, n)}
	if r.Header.Get("X-Amz-Copy-Source") != "" {
		src, err := s.origemCopia(w, r, quem)
		if err != nil {
			return err
		}
		de, ate := int64(0), src.Tam-1
		if f := r.Header.Get("X-Amz-Copy-Source-Range"); f != "" {
			var tem bool
			if de, ate, tem, err = lerFaixa(f, src.Tam); err != nil || !tem {
				return eArgumento
			}
		}
		if ate-de+1 > maxPut {
			return eGrande
		}
		return demorado(w, m, func() (any, error) {
			ctx := context.WithoutCancel(r.Context())
			l, err := s.c.abrir(ctx, src, de, ate-de+1)
			if err != nil {
				return nil, err
			}
			defer l.Close()
			if err := s.c.gravar(ctx, m, l, ate-de+1, nil); err != nil {
				return nil, err
			}
			return xmlCopia{xml.Name{Local: "CopyPartResult"}, m.hora().Format(dataISO), `"` + m.ETag + `"`}, nil
		})
	}
	c, err := novoCorpo(r, as)
	if err != nil {
		return err
	}
	if c.Tam < 0 {
		return eSemTamanho
	}
	if c.Tam > maxPut {
		return eGrande
	}
	m.Soma = map[string]string{}
	if err := s.c.gravar(r.Context(), m, &comSoma{c, m}, c.Tam, nil); err != nil {
		return err
	}
	w.Header().Set("ETag", `"`+m.ETag+`"`)
	for a, v := range m.Soma {
		w.Header().Set("X-Amz-Checksum-"+a, v)
	}
	w.WriteHeader(200)
	return nil
}

// partes devolve as partes de um envio. Com errMudanca, são as que se acharam, e
// pode haver outras só em um servidor fora do ar.
func (s *Servidor) partes(ctx context.Context, id string) (map[int]*Meta, []int, error) {
	r, ns := map[int]*Meta{}, []int{}
	err := s.c.listar(ctx, bPartes, id+"/", "", func(m *Meta) (string, bool) {
		if n, err := strconv.Atoi(path.Base(m.K)); err == nil {
			r[n] = m
			ns = append(ns, n)
		}
		return "", false
	})
	sort.Ints(ns)
	return r, ns, err
}

// limparEnvio apaga o envio e as partes que achar. O que faltar, limparEnvios leva.
func (s *Servidor) limparEnvio(ctx context.Context, b, k, id string) error {
	if err := s.c.apagar(ctx, bEnvios, chaveEnvio(b, k, id)); err != nil {
		return err
	}
	ps, _, err := s.partes(ctx, id)
	if errors.Is(err, errMudanca) {
		slog.Warn("podem ter sobrado partes do envio, que serão limpas depois", "envio", id)
		err = nil
	}
	for _, p := range ps {
		if e := s.c.apagar(ctx, p.B, p.K); e != nil {
			err = e
		}
	}
	return err
}

// juntar lê as partes em sequência, como se fossem um arquivo só.
type juntar struct {
	c     *Cluster
	ctx   context.Context
	ps    []*Meta
	atual *leitor
	soma  hash.Hash
}

func (j *juntar) Read(p []byte) (int, error) {
	for {
		if j.atual == nil {
			if len(j.ps) == 0 {
				return 0, io.EOF
			}
			l, err := j.c.abrir(j.ctx, j.ps[0], 0, j.ps[0].Tam)
			if err != nil {
				return 0, err
			}
			j.atual, j.ps = l, j.ps[1:]
		}
		n, err := j.atual.Read(p)
		if err == io.EOF {
			j.atual.Close()
			j.atual = nil
			if n == 0 {
				continue
			}
			err = nil
		}
		if j.soma != nil {
			j.soma.Write(p[:n])
		}
		return n, err
	}
}

func (s *Servidor) concluirEnvio(w http.ResponseWriter, r *http.Request, balde, chave string, as *ctxAssin) error {
	if t, err := travaDoPedido(r); err != nil || t != nil {
		return &Erro{"InvalidArgument", "A trava vai no início do envio em partes, não na conclusão.", 400}
	}
	id := r.URL.Query().Get("uploadId")
	// Aqui o x-amz-checksum-* fala do objeto inteiro, não do corpo deste pedido.
	algo, somaEsp := "", ""
	for a := range somas {
		if v := r.Header.Get("X-Amz-Checksum-" + a); v != "" {
			algo, somaEsp = a, v
			r.Header.Del("X-Amz-Checksum-" + a)
		}
	}
	corpo, err := lerPequeno(r, as, 4<<20)
	if err != nil {
		return err
	}
	type xparte struct {
		PartNumber        int
		ETag              string
		ChecksumCRC32     string
		ChecksumCRC32C    string
		ChecksumCRC64NVME string
		ChecksumSHA1      string
		ChecksumSHA256    string
	}
	var p struct {
		XMLName xml.Name `xml:"CompleteMultipartUpload"`
		Part    []xparte
	}
	if xml.Unmarshal(corpo, &p) != nil || len(p.Part) == 0 || len(p.Part) > 10000 {
		return eXML
	}
	type xres struct {
		XMLName                     xml.Name `xml:"CompleteMultipartUploadResult"`
		X                           string   `xml:"xmlns,attr"`
		Location, Bucket, Key, ETag string
	}
	responder := func(etag string) xres {
		return xres{X: xmlnsS3, Location: "/" + balde + "/" + codURI(chave, false), Bucket: balde, Key: chave, ETag: `"` + etag + `"`}
	}
	env, err := s.envio(r.Context(), balde, chave, id)
	if errors.Is(err, eSemEnvio) {
		// O cliente pode estar repetindo um pedido que já deu certo.
		if m, e := s.c.ler(r.Context(), balde, chave); e == nil && id != "" && m.Envio == id {
			porVersao(w, m)
			return escreverXML(w, 200, responder(m.ETag))
		}
	}
	if err != nil {
		return err
	}
	cond, err := s.condicaoEscrita(r)
	if err != nil {
		return err
	}
	tem, _, falta := s.partes(r.Context(), id)
	if falta != nil && !errors.Is(falta, errMudanca) {
		return falta
	}
	var ps []*Meta
	var total int64
	h := md5.New()
	for i, x := range p.Part {
		if i > 0 && x.PartNumber <= p.Part[i-1].PartNumber {
			return eOrdemPartes
		}
		m := tem[x.PartNumber]
		if m == nil && falta != nil {
			return falta
		}
		if m == nil || strings.Trim(x.ETag, `"`) != m.ETag {
			return eParte
		}
		for a, v := range map[string]string{"crc32": x.ChecksumCRC32, "crc32c": x.ChecksumCRC32C, "crc64nvme": x.ChecksumCRC64NVME, "sha1": x.ChecksumSHA1, "sha256": x.ChecksumSHA256} {
			if g := m.Soma[a]; v != "" && g != "" && v != g {
				return eParte
			}
		}
		if i < len(p.Part)-1 && m.Tam < minParte {
			return ePequeno
		}
		b, _ := hex.DecodeString(m.ETag)
		h.Write(b)
		ps = append(ps, m)
		total += m.Tam
	}
	if total > maxTotal {
		return eGrande
	}
	m := env.Meta
	m.ETag = fmt.Sprintf("%x-%d", h.Sum(nil), len(ps))
	m.Envio = id
	if cond == nil {
		if err := s.c.reservar(r.Context(), m); err != nil {
			return err
		}
	}
	return demorado(w, m, func() (any, error) {
		ctx := context.WithoutCancel(r.Context())
		j := &juntar{c: s.c, ctx: ctx, ps: ps}
		var src io.Reader = j
		if somaEsp != "" && !strings.Contains(somaEsp, "-") {
			j.soma = somas[algo]()
			src = &conferirSoma{j, algo, somaEsp, m}
		}
		if err := s.c.gravar(ctx, m, src, total, cond); err != nil {
			return nil, err
		}
		if err := s.limparEnvio(ctx, balde, chave, id); err != nil {
			slog.Warn("sobras do envio serão limpas depois", "erro", err)
		}
		return responder(m.ETag), nil
	})
}

type conferirSoma struct {
	*juntar
	algo, esp string
	m         *Meta
}

func (c *conferirSoma) Read(p []byte) (int, error) {
	n, err := c.juntar.Read(p)
	if err == io.EOF {
		if base64.StdEncoding.EncodeToString(c.soma.Sum(nil)) != c.esp {
			return n, eMD5
		}
		c.m.Soma = map[string]string{c.algo: c.esp}
	}
	return n, err
}

func (s *Servidor) cancelarEnvio(w http.ResponseWriter, r *http.Request, balde, chave string) error {
	id := r.URL.Query().Get("uploadId")
	if _, err := s.envio(r.Context(), balde, chave, id); err != nil {
		return err
	}
	if err := s.limparEnvio(r.Context(), balde, chave, id); err != nil {
		return err
	}
	w.WriteHeader(204)
	return nil
}

func (s *Servidor) listarPartes(w http.ResponseWriter, r *http.Request, balde, chave string) error {
	q := r.URL.Query()
	id := q.Get("uploadId")
	if _, err := s.envio(r.Context(), balde, chave, id); err != nil {
		return err
	}
	ps, ns, err := s.partes(r.Context(), id)
	if err != nil {
		return err
	}
	type xp struct {
		PartNumber         int
		LastModified, ETag string
		Size               int64
	}
	var res struct {
		XMLName               xml.Name `xml:"ListPartsResult"`
		X                     string   `xml:"xmlns,attr"`
		Bucket, Key, UploadId string
		Initiator, Owner      xmlDono
		StorageClass          string
		PartNumberMarker      int
		NextPartNumberMarker  int
		MaxParts              int
		IsTruncated           bool
		Part                  []xp
	}
	res.X, res.Bucket, res.Key, res.UploadId, res.StorageClass = xmlnsS3, balde, chave, id, "STANDARD"
	res.Initiator, res.Owner = donoPadrao, donoPadrao
	res.PartNumberMarker, _ = strconv.Atoi(q.Get("part-number-marker"))
	res.MaxParts = 1000
	if v, err := strconv.Atoi(q.Get("max-parts")); err == nil && v > 0 {
		res.MaxParts = min(v, 1000)
	}
	for _, n := range ns {
		if n <= res.PartNumberMarker {
			continue
		}
		if len(res.Part) == res.MaxParts {
			res.IsTruncated = true
			break
		}
		m := ps[n]
		res.Part = append(res.Part, xp{n, m.hora().Format(dataISO), `"` + m.ETag + `"`, m.Tam})
		res.NextPartNumberMarker = n
	}
	return escreverXML(w, 200, res)
}

func (s *Servidor) listarEnvios(w http.ResponseWriter, r *http.Request, balde string) error {
	q := r.URL.Query()
	type xu struct {
		Key, UploadId    string
		Initiator, Owner xmlDono
		StorageClass     string
		Initiated        string
	}
	var res struct {
		XMLName            xml.Name `xml:"ListMultipartUploadsResult"`
		X                  string   `xml:"xmlns,attr"`
		Bucket             string
		KeyMarker          string
		UploadIdMarker     string
		NextKeyMarker      string `xml:",omitempty"`
		NextUploadIdMarker string `xml:",omitempty"`
		Prefix             string
		MaxUploads         int
		IsTruncated        bool
		Upload             []xu
	}
	res.X, res.Bucket, res.Prefix, res.MaxUploads = xmlnsS3, balde, q.Get("prefix"), 1000
	res.KeyMarker, res.UploadIdMarker = q.Get("key-marker"), q.Get("upload-id-marker")
	desde := ""
	if res.KeyMarker != "" {
		desde = chaveEnvio(balde, res.KeyMarker, res.UploadIdMarker) + "\x00"
		if res.UploadIdMarker == "" {
			desde = depoisDoPrefixo(balde + "/" + res.KeyMarker + "/")
		}
	}
	err := s.c.listar(r.Context(), bEnvios, balde+"/"+res.Prefix, desde, func(m *Meta) (string, bool) {
		var e Envio
		if json.Unmarshal(m.Dados, &e) != nil || !strings.HasPrefix(e.Meta.K, res.Prefix) {
			return "", false
		}
		if len(res.Upload) == res.MaxUploads {
			res.IsTruncated = true
			u := res.Upload[len(res.Upload)-1]
			res.NextKeyMarker, res.NextUploadIdMarker = u.Key, u.UploadId
			return "", true
		}
		res.Upload = append(res.Upload, xu{e.Meta.K, path.Base(m.K), donoPadrao, donoPadrao, "STANDARD", time.UnixMilli(e.Ini).UTC().Format(dataISO)})
		return "", false
	})
	if err != nil {
		return err
	}
	return escreverXML(w, 200, res)
}
