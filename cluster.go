package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type No struct {
	url     string
	local   bool
	foraAte atomic.Int64
}

// Cluster distribui e replica os objetos. Com um servidor só, tudo é local.
type Cluster struct {
	nos     []*No
	eu      *No
	copias  int
	arm     *Armazem
	kek     []byte
	segredo []byte
	http    *http.Client
	travas  [256]sync.Mutex
	reparo  chan struct{}
	// veja distribuicao.go
	distribuido atomic.Bool
	distID      string
	viu         atomic.Pointer[map[string]string]
	// sinais para a tela de estado
	corrompidos atomic.Int64
	perdidos    atomic.Int64 // conteúdos sem nenhuma cópia boa, na última volta do reparo
	presas      atomic.Int64 // registros que a trava de objetos recusou em outro servidor, na mesma volta
	avisados    sync.Map     // os que já foram para os registros
	ultReparo   atomic.Int64
	// versiona diz o estado do versionamento de um balde ("" = nunca ligado).
	// Sem "agora", a resposta pode ter alguns segundos.
	versiona func(ctx context.Context, balde string, agora bool) (string, error)
	// regraTrava diz a trava de objetos de um balde (nil = desligada). A resposta
	// pode ter alguns segundos.
	regraTrava func(ctx context.Context, balde string) (*RegraTrava, error)
	relogio    cache[[2]time.Time] // veja horaSegura
	// segura impede que saia o balde que acabou de receber um objeto, ou diz que
	// ele já saiu. Só em cluster; com um servidor, basta a trava saida.
	segura func(ctx context.Context, balde string) error
	saida  sync.RWMutex // remover um balde espera as gravações em curso
}

var errQuorum = errors.New("servidores insuficientes no ar para garantir a operação")

// errPerdido diz que todos os servidores responderam, e nenhum tem o conteúdo bom.
var errPerdido = fmt.Errorf("nenhum servidor tem uma cópia boa do conteúdo: %w", errQuorum)

// Uma exclusão precisa ser lembrada por este tempo, para que um servidor que
// ficou fora do ar não ressuscite o arquivo ao voltar.
const vidaExclusao = 10 * 24 * time.Hour

func novoCluster(urls []string, eu string, copias int, arm *Armazem, mestra []byte) *Cluster {
	c := &Cluster{copias: copias, arm: arm, kek: derivar(mestra, "dados"), segredo: derivar(mestra, "interno"), reparo: make(chan struct{}, 1)}
	c.relogio.ttl = 5 * time.Second
	for _, u := range urls {
		n := &No{url: u, local: u == eu}
		if n.local {
			c.eu = n
		}
		c.nos = append(c.nos, n)
	}
	c.http = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 15 * time.Second}).DialContext,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			DisableCompression:    true,
		}}
	return c
}

func (c *Cluster) unico() bool  { return len(c.nos) == 1 }
func (c *Cluster) escrita() int { return c.copias/2 + 1 }
func (c *Cluster) leitura() int { return c.copias - c.escrita() + 1 }

// ordem devolve todos os nós do mais ao menos indicado para guardar o item
// (rendezvous hashing). Os primeiros "copias" são os donos. Ao entrar um
// servidor novo, só a parte que cabe a ele muda de lugar.
func (c *Cluster) ordem(b, k string) []*No {
	if c.unico() {
		return c.nos
	}
	b, k = origem(b, k) // as versões moram junto do objeto
	type p struct {
		n *No
		h [32]byte
	}
	ps := make([]p, len(c.nos))
	for i, n := range c.nos {
		ps[i] = p{n, sha256.Sum256([]byte(n.url + "\x00" + b + "\x00" + k))}
	}
	sort.Slice(ps, func(i, j int) bool { return bytes.Compare(ps[i].h[:], ps[j].h[:]) > 0 })
	r := make([]*No, len(ps))
	for i := range ps {
		r[i] = ps[i].n
	}
	return r
}

func (c *Cluster) donos(b, k string) []*No { return c.ordem(b, k)[:c.copias] }

// ---------- conversa entre servidores ----------

type erroRemoto struct {
	status int
	msg    string
}

func (e *erroRemoto) Error() string { return fmt.Sprintf("servidor respondeu %d: %s", e.status, e.msg) }

// ehErro é errors.Is que vale também para o erro que veio de outro servidor.
func ehErro(err, alvo error) bool {
	var re *erroRemoto
	return errors.Is(err, alvo) || errors.As(err, &re) && re.msg == alvo.Error()
}

func (c *Cluster) assinar(metodo, uri, ts, sha string) string {
	return hex.EncodeToString(hmac256(c.segredo, metodo+"\n"+uri+"\n"+ts+"\n"+sha))
}

// assinarResposta amarra a resposta ao pedido que a causou: quem estiver no
// meio da rede não consegue forjar nem reaproveitar respostas.
func (c *Cluster) assinarResposta(assinPedido string, status int, corpo []byte) string {
	return hex.EncodeToString(hmac256(c.segredo, "resposta\n"+assinPedido+"\n"+strconv.Itoa(status)+"\n"+sha256hex(corpo)))
}

func (c *Cluster) conferirResposta(resp *http.Response, corpo []byte) error {
	esp := c.assinarResposta(resp.Request.Header.Get("X-Paiol-Assinatura"), resp.StatusCode, corpo)
	if !hmac.Equal([]byte(esp), []byte(resp.Header.Get("X-Paiol-Assinatura"))) {
		return errors.New("resposta sem assinatura válida")
	}
	return nil
}

const maxResposta = 256 << 20

func (c *Cluster) lerResposta(resp *http.Response, v any) error {
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResposta))
	if err != nil {
		return err
	}
	if err := c.conferirResposta(resp, b); err != nil {
		return err
	}
	if v == nil {
		return nil
	}
	return json.Unmarshal(b, v)
}

func (c *Cluster) pedir(ctx context.Context, n *No, metodo, caminho string, q url.Values, corpo io.Reader, shaCorpo string) (*http.Response, error) {
	if time.Now().UnixNano() < n.foraAte.Load() {
		return nil, errors.New("servidor fora do ar: " + n.url)
	}
	uri := caminho
	if len(q) > 0 {
		uri += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, metodo, n.url+uri, corpo)
	if err != nil {
		return nil, err
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("X-Paiol-Hora", ts)
	req.Header.Set("X-Paiol-Corpo", shaCorpo)
	req.Header.Set("X-Paiol-Assinatura", c.assinar(metodo, uri, ts, shaCorpo))
	resp, err := c.http.Do(req)
	if err != nil {
		var oe *net.OpError
		if errors.As(err, &oe) && oe.Op == "dial" {
			n.foraAte.Store(time.Now().Add(3 * time.Second).UnixNano())
		}
		return nil, err
	}
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if err := c.conferirResposta(resp, b); err != nil {
			return nil, &erroRemoto{resp.StatusCode, err.Error() + ": " + strings.TrimSpace(string(b))}
		}
		switch resp.StatusCode {
		case 404:
			return nil, errNaoExiste
		case 507:
			return nil, errSemEspaco
		}
		return nil, &erroRemoto{resp.StatusCode, strings.TrimSpace(string(b))}
	}
	return resp, nil
}

func (c *Cluster) pedirJSON(ctx context.Context, n *No, metodo, caminho string, q url.Values, envia, recebe any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var corpo io.Reader
	sha := sha256hex(nil)
	if envia != nil {
		b, err := json.Marshal(envia)
		if err != nil {
			return err
		}
		corpo, sha = bytes.NewReader(b), sha256hex(b)
	}
	resp, err := c.pedir(ctx, n, metodo, caminho, q, corpo, sha)
	if err != nil {
		return err
	}
	return c.lerResposta(resp, recebe)
}

func (c *Cluster) noMeta(ctx context.Context, n *No, b, k string) (*Meta, error) {
	if n.local {
		return c.arm.meta(b, k)
	}
	m := &Meta{}
	err := c.pedirJSON(ctx, n, "GET", "/i/meta", url.Values{"b": {b}, "k": {k}}, nil, m)
	if errors.Is(err, errNaoExiste) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return m, nil
}

func (c *Cluster) noConfirmar(ctx context.Context, n *No, m *Meta) error {
	if n.local {
		return c.arm.confirmar(m)
	}
	return c.pedirJSON(ctx, n, "POST", "/i/confirmar", nil, m, nil)
}

type respBlob struct {
	Sha string `json:"sha"`
	Tam int64  `json:"tam"`
}

func (c *Cluster) noGravarBlob(ctx context.Context, n *No, id string, r io.Reader, sha string) (string, int64, error) {
	if n.local {
		return c.arm.gravarBlob(id, r, sha)
	}
	resp, err := c.pedir(ctx, n, "PUT", "/i/blob/"+id, url.Values{"sha": {sha}}, struct{ io.Reader }{r}, "-")
	if err != nil {
		return "", 0, err
	}
	var x respBlob
	err = c.lerResposta(resp, &x)
	return x.Sha, x.Tam, err
}

// leitorVigiado cancela a leitura se o outro lado parar de mandar dados.
type leitorVigiado struct {
	io.ReadCloser
	cancel context.CancelFunc
	t      *time.Timer
}

func (l *leitorVigiado) Read(p []byte) (int, error) {
	l.t.Reset(15 * time.Second)
	n, err := l.ReadCloser.Read(p)
	l.t.Stop() // quem consome devagar não é culpa do servidor de origem
	return n, err
}
func (l *leitorVigiado) Close() error { l.t.Stop(); l.cancel(); return l.ReadCloser.Close() }

func (c *Cluster) noLerBlob(ctx context.Context, n *No, id string, de int64) (io.ReadCloser, error) {
	if n.local {
		return c.arm.abrirUso(id, de)
	}
	ctx, cancel := context.WithCancel(ctx)
	t := time.AfterFunc(15*time.Second, cancel)
	resp, err := c.pedir(ctx, n, "GET", "/i/blob/"+id, url.Values{"de": {strconv.FormatInt(de, 10)}}, nil, sha256hex(nil))
	if err != nil {
		t.Stop()
		cancel()
		return nil, err
	}
	t.Stop()
	return &leitorVigiado{resp.Body, cancel, t}, nil
}

type respLista struct {
	R   []*Meta `json:"r"`
	Fim bool    `json:"fim"`
}

func (c *Cluster) noListar(ctx context.Context, n *No, b, prefixo, desde string, lim int) (respLista, error) {
	var x respLista
	var err error
	if n.local {
		x.R, x.Fim, err = c.arm.listar(b, prefixo, desde, lim)
		return x, err
	}
	err = c.pedirJSON(ctx, n, "GET", "/i/listar", url.Values{"b": {b}, "p": {prefixo}, "d": {desde}, "n": {strconv.Itoa(lim)}}, nil, &x)
	return x, err
}

func (c *Cluster) manipuladorInterno() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		rc.SetWriteDeadline(time.Now().Add(60 * time.Second))
		inteiro := &fimCorpo{r: r.Body}
		defer func() {
			if r.ContentLength != 0 && !inteiro.fim {
				rc.SetReadDeadline(time.Now().Add(5 * time.Second))
			}
		}()
		r.Body = struct {
			io.Reader
			io.Closer
		}{inteiro, r.Body}
		ts, sha := r.Header.Get("X-Paiol-Hora"), r.Header.Get("X-Paiol-Corpo")
		seg, _ := strconv.ParseInt(ts, 10, 64)
		if !hmac.Equal([]byte(r.Header.Get("X-Paiol-Assinatura")), []byte(c.assinar(r.Method, r.RequestURI, ts, sha))) {
			http.Error(w, "assinatura inválida", 403)
			return
		}
		if d := time.Since(time.Unix(seg, 0)); d > 5*time.Minute || d < -5*time.Minute {
			http.Error(w, "relógios dessincronizados", 403)
			return
		}
		responder := func(v any, err error) {
			status := 200
			var b []byte
			if err == nil {
				b, err = json.Marshal(v)
			}
			switch {
			case errors.Is(err, errNaoExiste):
				status = 404
			case errors.Is(err, errSemEspaco):
				status = 507
			case err != nil:
				status = 500
			}
			if err != nil {
				b = []byte(err.Error())
				b = b[:min(len(b), 1000)]
			}
			http.NewResponseController(w).SetWriteDeadline(time.Now().Add(60 * time.Second))
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Paiol-Assinatura", c.assinarResposta(r.Header.Get("X-Paiol-Assinatura"), status, b))
			w.WriteHeader(status)
			w.Write(b)
		}
		q := r.URL.Query()
		lerCorpo := func(v any) error {
			b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
			if err != nil {
				return err
			}
			if sha256hex(b) != sha {
				return errors.New("corpo adulterado")
			}
			return json.Unmarshal(b, v)
		}
		id, ehBlob := strings.CutPrefix(r.URL.Path, "/i/blob/")
		switch {
		case ehBlob && r.Method == "PUT":
			s, t, err := c.arm.gravarBlob(id, &corpoComPrazo{r: r.Body, rc: http.NewResponseController(w)}, q.Get("sha"))
			responder(respBlob{s, t}, err)
		case ehBlob && r.Method == "GET":
			de, _ := strconv.ParseInt(q.Get("de"), 10, 64)
			f, err := c.arm.abrirUso(id, max(de, 0))
			if err != nil {
				responder(nil, err)
				return
			}
			defer f.Close()
			io.CopyBuffer(&saidaComPrazo{w: w, rc: http.NewResponseController(w)}, struct{ io.Reader }{f}, make([]byte, 128<<10))
		case r.URL.Path == "/i/meta":
			m, err := c.arm.meta(q.Get("b"), q.Get("k"))
			if err == nil && m == nil {
				err = errNaoExiste
			}
			responder(m, err)
		case r.URL.Path == "/i/listar":
			lim, _ := strconv.Atoi(q.Get("n"))
			ms, fim, err := c.arm.listar(q.Get("b"), q.Get("p"), q.Get("d"), min(max(lim, 1), 2000))
			responder(respLista{ms, fim}, err)
		case r.URL.Path == "/i/versoes" && r.Method == "POST":
			var ks [][2]string
			err := lerCorpo(&ks)
			var vs []string
			if err == nil {
				vs, err = c.arm.versoes(ks)
			}
			responder(vs, err)
		case r.URL.Path == "/i/confirmar" && r.Method == "POST":
			m := &Meta{}
			err := lerCorpo(m)
			if err == nil {
				err = c.arm.confirmar(m)
			}
			responder(true, err)
		case r.URL.Path == "/i/prometer" && r.Method == "POST":
			var p pedidoPromessa
			err := lerCorpo(&p)
			var x respPromessa
			if err == nil {
				x, err = c.arm.prometer(p.B, p.K, p.V)
			}
			responder(x, err)
		case r.URL.Path == "/i/aceitar" && r.Method == "POST":
			m := &Meta{}
			err := lerCorpo(m)
			var x respPromessa
			if err == nil {
				x, err = c.arm.aceitar(m)
			}
			responder(x, err)
		case r.URL.Path == "/i/distribuicao":
			responder(c.distribuicaoLocal(), nil)
		case r.URL.Path == "/i/estado":
			responder(c.estadoLocal(), nil)
		default:
			http.Error(w, "não existe", 404)
		}
	})
}

// ---------- operações ----------

type resMeta struct {
	m   *Meta
	err error
}

func maisNovo(a, b *Meta) *Meta {
	if a == nil || (b != nil && b.V > a.V) {
		return b
	}
	return a
}

// registro lê o registro mais novo, mesmo que seja uma exclusão. Com
// errMudanca, devolve também o que achou, para quem não depende da certeza.
func (c *Cluster) registro(ctx context.Context, b, k string) (*Meta, error) {
	if c.unico() {
		return c.arm.meta(b, k)
	}
	ordem := c.ordem(b, k)
	consultar := func(nos []*No, precisa int) (*Meta, int) {
		ch := make(chan resMeta, len(nos))
		for _, n := range nos {
			go func() {
				m, err := c.noMeta(ctx, n, b, k)
				ch <- resMeta{m, err}
			}()
		}
		var melhor *Meta
		ok := 0
		for range nos {
			r := <-ch
			if r.err != nil {
				continue
			}
			ok++
			melhor = maisNovo(melhor, r.m)
			if ok >= precisa {
				break
			}
		}
		return melhor, ok
	}
	certo := c.distribuido.Load()
	precisa := c.leitura()
	if !certo {
		precisa = c.copias
	}
	m, ok := consultar(ordem[:c.copias], precisa)
	if ok < c.leitura() {
		return nil, errQuorum
	}
	falhas := c.copias - ok
	// Logo após incluir um servidor, o item pode ainda estar só no dono antigo.
	if (m == nil || !certo) && len(ordem) > c.copias {
		resto := ordem[c.copias:]
		x, ok := consultar(resto, len(resto))
		m = maisNovo(m, x)
		falhas += len(resto) - ok
	}
	if !certo && (falhas >= c.escrita() || falhas > 0 && m == nil) {
		return m, errMudanca
	}
	return m, nil
}

// emTodos lê o registro mais novo entre todos os servidores no ar, donos ou não.
func (c *Cluster) emTodos(ctx context.Context, b, k string) (m *Meta) {
	ch := make(chan *Meta, len(c.nos))
	for _, n := range c.nos {
		go func() {
			x, err := c.noMeta(ctx, n, b, k)
			if err != nil {
				x = nil
			}
			ch <- x
		}()
	}
	for range c.nos {
		m = maisNovo(m, <-ch)
	}
	return m
}

// ler devolve o registro vigente ou errNaoExiste. Marcador de exclusão conta
// como inexistente, menos em _versoes, onde ele é um item como os outros.
func (c *Cluster) ler(ctx context.Context, b, k string) (*Meta, error) {
	m, err := c.registro(ctx, b, k)
	if err != nil {
		return nil, err
	}
	if !m.vivo() || m.Marca && b != bVersoes {
		return nil, errNaoExiste
	}
	return m, nil
}

func proximaVersao(ant *Meta) string {
	agora := time.Now().UnixNano()
	if ant != nil {
		if v, err := strconv.ParseInt(strings.SplitN(ant.V, "-", 2)[0], 10, 64); err == nil && v >= agora {
			agora = v + 1
		}
	}
	return fmt.Sprintf("%020d-%s", agora, hexAleatorio(4))
}

func (c *Cluster) trava(b, k string) *sync.Mutex {
	b, k = origem(b, k)
	h := fnv.New32a()
	h.Write([]byte(b + "\x00" + k))
	return &c.travas[h.Sum32()%256]
}

// publicar grava o registro na maioria dos donos dados. Em balde versionado,
// cada gravação vira uma versão e a exclusão vira um marcador.
func (c *Cluster) publicar(ctx context.Context, m *Meta, nos []*No, cond func(*Meta) error) error {
	ctx = context.WithoutCancel(ctx) // cliente que desiste não deixa gravação pela metade
	if c.unico() && !interno(m.B) {
		c.saida.RLock()
		defer c.saida.RUnlock()
	}
	est, err := c.estadoVersoes(ctx, m.B)
	if err != nil {
		return err
	}
	regra, err := c.regraDe(ctx, m.B)
	if err != nil {
		return err
	}
	if regra != nil {
		est = versAtivo // com trava, o versionamento não é suspenso
	}
	if !m.Del && !interno(m.B) { // a trava nasce com o objeto, no mesmo registro
		if err := regra.travarNovo(m); err != nil {
			return err
		}
	}
	if c.unico() {
		t := c.trava(m.B, m.K)
		t.Lock()
		defer t.Unlock()
	}
	ant, err := c.registro(ctx, m.B, m.K)
	incerto := errors.Is(err, errMudanca) // só atrapalha quem depende do que havia
	if err != nil && (!incerto || cond != nil) {
		return err
	}
	if est == "" && (incerto || ant != nil && ant.Vid != "") {
		// Outro servidor já grava versões aqui: o que este lembra do balde
		// ficou velho. Uma exclusão sem marcador seria desfeita pelo reparo.
		if est, err = c.estadoVersoesAgora(ctx, m.B); err != nil {
			return err
		}
		if est == "" && ant != nil && ant.Vid != "" { // a mudança do balde ainda está a caminho da maioria
			est = versAtivo
		}
	}
	if cond != nil {
		vig := ant
		if !vig.vivo() || vig.Marca {
			vig = nil
		}
		if err := cond(vig); err != nil {
			return err
		}
	}
	if est != "" && m.Del {
		m.Del, m.Marca = false, true
	}
	if m.V == "" {
		m.V = proximaVersao(ant)
		if est != "" {
			m.numerar(est)
		}
	} else if ant != nil && ant.V >= m.V && (ant.Del || ant.seq() < m.Seq) {
		// Número reservado antes, e o que passou na frente já foi apagado: esta
		// é a versão mais nova que existe, então é ela a vigente.
		m.VCop, m.V = m.V, versaoTroca(ant.V)
	}
	if m.Vid != "" && m.Vid != vidNulo && ant.vivo() && ant.Vid == "" {
		// O objeto de antes do versionamento vira a versão "null". Precisa
		// estar a salvo na maioria antes de deixar de ser o vigente.
		err := c.espalhar(ctx, ant.comoVersao(), c.donos(m.B, m.K))
		if errors.Is(err, errPerdido) {
			// Sem cópia boa, não há o que pôr a salvo, a não ser que o conteúdo
			// falte porque outro já o trocou. O registro fica com quem o tem.
			if x := c.emTodos(ctx, m.B, m.K); x != nil && x.V == ant.V {
				err = nil
			}
		}
		if err != nil {
			return err
		}
	}
	if m.Vid != "" && m.Vid != vidNulo && ant != nil && ant.Del && ant.Vid == "" && !ant.deTroca() && !c.unico() {
		// Foi apagado antes do versionamento. A marca sai do lugar agora, e um
		// servidor que perdeu a exclusão faria da cópia velha a versão "null".
		morta := &Meta{B: bVersoes, K: chaveVersao(m.B, m.K, vidNulo), V: ant.V, Vid: vidNulo, Seq: ant.seq(), Del: true, Mod: time.Now().UnixMilli()}
		// Mas se a marca é a sobra de uma exclusão que falhou, há uma "null" viva.
		if x, err := c.nula(ctx, m.B, m.K); err != nil && !errors.Is(err, errMudanca) {
			return err
		} else if !x.vivo() {
			if err := c.espalhar(ctx, morta, c.donos(m.B, m.K)); err != nil {
				return err
			}
		}
	}
	if err := c.espalhar(ctx, m, nos); err != nil || c.unico() {
		return err
	}
	// Só com o objeto já na maioria: ou quem remove o balde o encontra na lista,
	// ou a marca da remoção é vista aqui.
	if c.segura != nil && !interno(m.B) && !m.Del && !m.Marca {
		if err := c.segura(ctx, m.B); err != nil {
			return err
		}
	}
	if est == "" {
		if !m.Del || interno(m.B) {
			return nil
		}
		// O versionamento pode ter sido ligado depois da leitura do balde. Quem já
		// guardou versões daqui faria o objeto voltar: a exclusão vira marcador.
		if est, err = c.estadoVersoesAgora(ctx, m.B); err != nil || est == "" {
			return err
		}
		m.Del, m.Marca, m.V = false, true, proximaVersao(m)
		m.numerar(est)
		if err := c.espalhar(ctx, m, nos); err != nil {
			return err
		}
	}
	// Quem passou na frente pode ter sido apagado de vez no meio-tempo. Quem
	// apagou não viu esta versão; então é aqui que ela vira a vigente.
	vig, err := c.registro(ctx, m.B, m.K)
	if err != nil {
		return err
	}
	if !vig.vivo() || vig.seq() < m.seq() {
		return c.acertarVigente(ctx, m.B, m.K, m.V)
	}
	return nil
}

// espalhar confirma o registro nos servidores dados e exige a maioria.
func (c *Cluster) espalhar(ctx context.Context, m *Meta, nos []*No) error {
	ch := make(chan error, len(nos))
	for _, n := range nos {
		go func() { ch <- c.entregar(ctx, n, m) }()
	}
	ok, falhas := 0, c.copias-len(nos)
	var ult error
	for range nos {
		if err := <-ch; err != nil {
			falhas++
			ult = err
		} else {
			ok++
		}
	}
	if falhas > 0 {
		c.pedirReparo()
	}
	if ok < c.escrita() {
		if (c.unico() || errors.Is(ult, errPerdido)) && ult != nil {
			return ult
		}
		return errQuorum
	}
	return nil
}

type pedidoPromessa struct {
	B string `json:"b"`
	K string `json:"k"`
	V string `json:"v"`
}

// mudarRegistro troca um registro por outro que depende dele, sem perder
// mudanças simultâneas. f recebe o atual (nil se não houver) e devolve o novo;
// pode ser chamada mais de uma vez.
//
// Em cluster, comparar a V lida na hora de gravar não bastaria: uma gravação
// aceita por um servidor só, com V maior, esconderia da próxima leitura outra
// já aceita pela maioria. Por isso são duas fases (Paxos, com a V como número
// da rodada): a maioria promete não aceitar rodadas menores e conta o que já
// tem; só então o valor novo, feito a partir do mais recente, é gravado. Duas
// maiorias sempre têm um servidor em comum, que recusa quem perdeu a vez.
//
// Todas as mudanças do registro precisam passar por aqui.
//
// Enquanto os registros não chegam aos donos certos (veja distribuicao.go), uma
// maioria deles não basta: é preciso ler o que cada servidor tem.
func (c *Cluster) mudarRegistro(ctx context.Context, b, k string, f func(vig *Meta) (*Meta, error)) error {
	ctx = context.WithoutCancel(ctx)
	mudar := func(ant *Meta, v string) (*Meta, error) {
		vig := ant
		if !vig.vivo() {
			vig = nil
		}
		m, err := f(vig)
		if err == nil {
			m.B, m.K, m.V, m.Mod = b, k, v, time.Now().UnixMilli()
		}
		return m, err
	}
	if c.unico() {
		t := c.trava(b, k)
		t.Lock()
		defer t.Unlock()
		ant, err := c.arm.meta(b, k)
		if err != nil {
			return err
		}
		m, err := mudar(ant, proximaVersao(ant))
		if err != nil {
			return err
		}
		return c.arm.confirmar(m)
	}
	ordem := c.ordem(b, k)
	donos := ordem[:c.copias]
	certo := c.distribuido.Load()
	if !certo && !c.mesmaLista(ctx) {
		return errMudanca
	}
	maior := ""
	var mudos []*No // donos que não responderam à última rodada
	// rodada consulta os donos e diz quantos aceitaram.
	rodada := func(caminho string, envia any, local func() (respPromessa, error)) (ant *Meta, ok int, err error) {
		type res struct {
			n   *No
			r   respPromessa
			err error
		}
		ch := make(chan res, len(donos))
		for _, n := range donos {
			go func() {
				x := res{n: n}
				if n.local {
					x.r, x.err = local()
				} else {
					x.err = c.pedirJSON(ctx, n, "POST", caminho, nil, envia, &x.r)
				}
				ch <- x
			}()
		}
		responderam, velhos := 0, 0
		mudos = nil
		for range donos {
			x := <-ch
			var re *erroRemoto
			if errors.As(x.err, &re) && re.status == 404 {
				velhos++
			}
			if x.err != nil {
				mudos = append(mudos, x.n)
				continue
			}
			responderam++
			maior = max(maior, x.r.V)
			// Vale também o que tem quem recusou: ele pode ser o único a ter o
			// registro. Se a gravação dele não chegou à maioria, partir dela é tão
			// certo quanto se ela tivesse chegado a quem prometeu.
			ant = maisNovo(ant, x.r.M)
			if x.r.OK {
				ok++
			}
		}
		if ok < len(donos) {
			c.pedirReparo()
		}
		if responderam < c.escrita() {
			if velhos > 0 {
				return nil, 0, &Erro{"ServiceUnavailable", "Há servidores com uma versão antiga do Paiol. Atualize todos antes de mudar baldes.", 503}
			}
			return nil, 0, errQuorum
		}
		return ant, ok, nil
	}
	minhas := map[string]bool{}
	for tent := range 25 {
		if tent > 0 { // quem perde espera um tempo ao acaso, para não perderem todos de novo
			time.Sleep(time.Duration(rand.Int63n(int64(min(10<<tent, 400)) * int64(time.Millisecond))))
		}
		v := proximaVersao(&Meta{V: maior})
		ant, ok, err := rodada("/i/prometer", pedidoPromessa{b, k, v}, func() (respPromessa, error) { return c.arm.prometer(b, k, v) })
		if err != nil {
			return err
		}
		if ok < c.escrita() {
			continue
		}
		// Logo após mudar a lista de servidores, o mais novo pode estar em um dono antigo.
		outros := ordem[c.copias:]
		if !certo {
			outros = append(mudos, outros...)
		}
		for _, n := range outros {
			if m, err := c.noMeta(ctx, n, b, k); err == nil {
				ant = maisNovo(ant, m)
			} else if !certo {
				return errMudanca // só ele pode saber que o registro existe
			}
		}
		if ant != nil && ant.V >= v {
			maior = max(maior, ant.V)
			continue
		}
		var m *Meta
		if ant != nil && minhas[ant.V] {
			// Uma tentativa anterior entrou, mas a resposta se perdeu: é só completar.
			x := *ant
			m, x.V = &x, v
		} else if m, err = mudar(ant, v); err != nil {
			return err
		}
		minhas[v] = true
		if _, ok, err = rodada("/i/aceitar", m, func() (respPromessa, error) { return c.arm.aceitar(m) }); err != nil {
			return err
		}
		if ok >= c.escrita() {
			return nil
		}
	}
	return errQuorum
}

// gravarRegistro grava um item sem conteúdo (chave, envio...).
func (c *Cluster) gravarRegistro(ctx context.Context, b, k string, dados any, cond func(*Meta) error) error {
	d, err := json.Marshal(dados)
	if err != nil {
		return err
	}
	return c.publicar(ctx, &Meta{B: b, K: k, Dados: d, Mod: time.Now().UnixMilli()}, c.donos(b, k), cond)
}

func (c *Cluster) apagar(ctx context.Context, b, k string) error {
	if _, err := c.ler(ctx, b, k); errors.Is(err, errNaoExiste) {
		if c.unico() {
			return nil
		}
		// Um só pode ter o registro: gravação sem maioria, ou conteúdo sem cópia
		// boa. Ou a marca de uma exclusão que falhou: só vale com a maioria.
		if m := c.emTodos(ctx, b, k); m == nil {
			return nil
		} else if m.Del {
			return c.espalhar(context.WithoutCancel(ctx), m, c.donos(b, k))
		}
	} else if err != nil && !errors.Is(err, errMudanca) { // sem saber se existe, deixa a marca
		return err
	}
	return c.publicar(ctx, &Meta{B: b, K: k, Del: true, Mod: time.Now().UnixMilli()}, c.donos(b, k), nil)
}

type destino struct {
	n    *No
	ch   chan []byte
	pr   *io.PipeReader
	pw   *io.PipeWriter
	fim  chan struct{}
	sha  string
	err  error
	fora bool
}

// gravar cifra e envia o conteúdo aos donos ao mesmo tempo, em fluxo (sem
// guardar o arquivo na memória). Nada fica visível se faltar um byte, se
// alguma conferência falhar ou se a maioria dos donos não confirmar.
func (c *Cluster) gravar(ctx context.Context, m *Meta, src io.Reader, tam int64, cond func(*Meta) error) error {
	h := md5.New()
	m.Tam = tam
	if m.Mod == 0 {
		m.Mod = time.Now().UnixMilli()
	}
	donos := c.donos(m.B, m.K)
	fechar := func() {
		if m.ETag == "" {
			m.ETag = hex.EncodeToString(h.Sum(nil))
		}
	}
	conferirFim := func() error {
		var x [1]byte
		for {
			n, err := src.Read(x[:])
			if n > 0 {
				return errTamanho
			}
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
		}
	}
	if tam == 0 {
		if err := conferirFim(); err != nil {
			return err
		}
		fechar()
		return c.publicar(ctx, m, donos, cond)
	}
	m.Blob = hexAleatorio(16)
	chave := aleatorio(32)
	m.Chave = embrulhar(c.kek, chave, m.B+"\x00"+m.K)
	gcm := novoGCM(chave)

	ctxB, cancel := context.WithCancel(ctx)
	defer cancel()
	var ds []*destino
	for _, n := range donos {
		d := &destino{n: n, ch: make(chan []byte, 16), fim: make(chan struct{})}
		d.pr, d.pw = io.Pipe()
		ds = append(ds, d)
		go func() {
			defer close(d.fim)
			d.sha, _, d.err = c.noGravarBlob(ctxB, n, m.Blob, d.pr, "")
			if d.err != nil {
				d.pr.CloseWithError(d.err)
			} else {
				d.pr.Close()
			}
		}()
		go func() {
			for b := range d.ch {
				if _, err := d.pw.Write(b); err != nil {
					for range d.ch {
					}
					return
				}
			}
			d.pw.Close() // só chega aqui com o envio completo; no erro, CloseWithError vem antes
		}()
	}
	abortar := func(err error) error {
		for _, d := range ds {
			d.pw.CloseWithError(errors.New("envio cancelado"))
			if !d.fora {
				close(d.ch)
			}
		}
		cancel()
		return err
	}
	sha := sha256.New()
	total := numBlocos(tam)
	resta := tam
	buf := make([]byte, tamBloco)
	for i := int64(0); i < total; i++ {
		p := buf[:min(resta, tamBloco)]
		if _, err := io.ReadFull(src, p); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				err = errTamanho
			}
			return abortar(err)
		}
		resta -= int64(len(p))
		h.Write(p)
		cif := gcm.Seal(make([]byte, 0, len(p)+tamTag), nonceBloco(i, i == total-1), p, nil)
		sha.Write(cif)
		vivos := 0
		var ult error
		for _, d := range ds {
			if d.fora {
				continue
			}
			select {
			case <-d.fim:
				d.fora, ult = true, d.err
				close(d.ch)
				continue
			case d.ch <- cif:
				vivos++
				continue
			default:
			}
			t := time.NewTimer(20 * time.Second)
			select {
			case d.ch <- cif:
				vivos++
			case <-d.fim:
				d.fora, ult = true, d.err
				close(d.ch)
			case <-t.C:
				d.fora, d.err = true, errors.New("servidor lento demais")
				d.pw.CloseWithError(d.err)
				close(d.ch)
			}
			t.Stop()
		}
		if vivos < c.escrita() {
			if !errors.Is(ult, errSemEspaco) {
				if ult != nil {
					slog.Warn("gravação sem servidores suficientes", "erro", ult)
				}
				ult = errQuorum
			}
			return abortar(ult)
		}
	}
	if err := conferirFim(); err != nil {
		return abortar(err)
	}
	fechar()
	m.Sha = hex.EncodeToString(sha.Sum(nil))
	for _, d := range ds {
		if !d.fora {
			close(d.ch)
		}
	}
	var bons []*No
	var ult error
	for _, d := range ds {
		if d.fora {
			continue
		}
		<-d.fim
		if d.err == nil && d.sha == m.Sha {
			bons = append(bons, d.n)
		} else {
			ult = d.err
			if ult == nil {
				ult = errCorrompido
			}
			slog.Warn("cópia não gravada", "servidor", d.n.url, "erro", ult)
		}
	}
	if len(bons) < c.escrita() {
		if errors.Is(ult, errSemEspaco) || c.unico() {
			return ult
		}
		return errQuorum
	}
	return c.publicar(ctx, m, bons, cond)
}

// leitor decifra um trecho do objeto. Se uma cópia falhar ou estiver
// corrompida no meio da leitura, continua do mesmo ponto em outro servidor.
type leitor struct {
	c   *Cluster
	ctx context.Context
	m   *Meta
	gcm interface {
		Open(dst, nonce, ciphertext, additionalData []byte) ([]byte, error)
	}
	fontes []*No
	atual  io.ReadCloser
	bloco  int64
	pular  int
	resta  int64
	buf    []byte
	pronto []byte
}

func (c *Cluster) abrir(ctx context.Context, m *Meta, de, tam int64) (*leitor, error) {
	l := &leitor{c: c, ctx: ctx, m: m, bloco: de / tamBloco, pular: int(de % tamBloco), resta: tam}
	if tam == 0 || m.Blob == "" {
		l.resta = 0
		return l, nil
	}
	b, k := origem(m.B, m.K)
	ch, err := desembrulhar(c.kek, m.Chave, b+"\x00"+k)
	if err != nil {
		return nil, err
	}
	l.gcm = novoGCM(ch)
	l.buf = make([]byte, tamBlocoCif)
	for _, n := range c.ordem(m.B, m.K) {
		if n.local {
			l.fontes = append([]*No{n}, l.fontes...)
		} else {
			l.fontes = append(l.fontes, n)
		}
	}
	// Lê o primeiro bloco já, para poder responder erro antes do cabeçalho.
	if err := l.encher(); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

func (l *leitor) encher() error {
	total := numBlocos(l.m.Tam)
	tam := int64(tamBloco)
	if l.bloco == total-1 {
		tam = l.m.Tam - l.bloco*tamBloco
	}
	cif := l.buf[:tam+tamTag]
	ausente, mudo := true, false
	for len(l.fontes) > 0 {
		n := l.fontes[0]
		var err error
		if l.atual == nil {
			l.atual, err = l.c.noLerBlob(l.ctx, n, l.m.Blob, l.bloco*tamBlocoCif)
		}
		if err == nil {
			ausente = false
			_, err = io.ReadFull(l.atual, cif)
		}
		if err == nil {
			p, e := l.gcm.Open(cif[:0], nonceBloco(l.bloco, l.bloco == total-1), cif, nil)
			if e == nil {
				l.bloco++
				p = p[l.pular:]
				l.pular = 0
				if int64(len(p)) > l.resta {
					p = p[:l.resta]
				}
				l.resta -= int64(len(p))
				l.pronto = p
				return nil
			}
			err = errCorrompido
		}
		if l.ctx.Err() != nil {
			return l.ctx.Err()
		}
		if !errors.Is(err, errNaoExiste) {
			mudo = true
			slog.Warn("cópia com problema, tentando outra", "servidor", n.url, "balde", l.m.B, "erro", err)
			if errors.Is(err, errCorrompido) || err == io.EOF || err == io.ErrUnexpectedEOF {
				l.c.corrompidos.Add(1)
				if n.local && !l.c.unico() {
					go l.c.curar(context.WithoutCancel(l.ctx), l.m)
				}
			}
		}
		if l.atual != nil {
			l.atual.Close()
			l.atual = nil
		}
		l.fontes = l.fontes[1:]
	}
	if ausente && mudo { // quem não respondeu pode ter o conteúdo
		return fmt.Errorf("%w: %w", errSemBlob, errQuorum)
	}
	if ausente {
		return errSemBlob
	}
	return errCorrompido
}

func (l *leitor) Read(p []byte) (int, error) {
	if len(l.pronto) == 0 {
		if l.resta == 0 {
			return 0, io.EOF
		}
		if err := l.encher(); err != nil {
			return 0, err
		}
	}
	n := copy(p, l.pronto)
	l.pronto = l.pronto[n:]
	return n, nil
}

func (l *leitor) Close() error {
	if l.atual != nil {
		l.atual.Close()
		l.atual = nil
	}
	return nil
}

// listar junta as listas de todos os servidores e chama f em ordem, só para
// itens vigentes. f devolve de onde continuar ("" = próximo item) e se deve parar.
func (c *Cluster) listar(ctx context.Context, b, prefixo, desde string, f func(*Meta) (string, bool)) error {
	return c.listarPag(ctx, b, prefixo, desde, 1000, f)
}

// listarPag começa com páginas de "pag" itens e cresce se precisar de mais. As
// partes de um envio vão até o fim mesmo quando podem faltar itens: quem conclui
// sabe quais procura. O erro sai do mesmo jeito.
func (c *Cluster) listarPag(ctx context.Context, b, prefixo, desde string, pag int, f func(*Meta) (string, bool)) error {
	var falta error
	for ; ; pag = min(pag*4, 1000) {
		rs := make([]respLista, len(c.nos))
		es := make([]error, len(c.nos))
		var wg sync.WaitGroup
		for i, n := range c.nos {
			wg.Add(1)
			go func() { defer wg.Done(); rs[i], es[i] = c.noListar(ctx, n, b, prefixo, desde, pag) }()
		}
		wg.Wait()
		falhas := 0
		junto := map[string]*Meta{}
		limite, fim := "", true
		for i := range rs {
			if es[i] != nil {
				falhas++
				continue
			}
			for _, m := range rs[i].R {
				junto[m.K] = maisNovo(junto[m.K], m)
			}
			if !rs[i].Fim {
				u := rs[i].R[len(rs[i].R)-1].K
				if fim || u < limite {
					limite = u
				}
				fim = false
			}
		}
		// Todo item está em ao menos "escrita" servidores: até escrita-1
		// ausentes, a lista ainda é completa. Antes de tudo chegar aos donos, um
		// item pode estar em um só (veja distribuicao.go).
		if falhas >= c.escrita() {
			return errQuorum
		}
		if falhas > 0 && !c.distribuido.Load() {
			if falta = errMudanca; b != bPartes {
				return falta
			}
		}
		ks := make([]string, 0, len(junto))
		for k := range junto {
			if fim || k <= limite {
				ks = append(ks, k)
			}
		}
		sort.Strings(ks)
		prox := limite + "\x00"
		for _, k := range ks {
			if k < desde || junto[k].Del || junto[k].Marca && b != bVersoes {
				continue
			}
			pula, parar := f(junto[k])
			if parar {
				return falta
			}
			if pula != "" {
				desde = pula
			}
		}
		if fim {
			return falta
		}
		desde = max(desde, prox)
	}
}

// ---------- manutenção ----------

func (c *Cluster) pedirReparo() {
	select {
	case c.reparo <- struct{}{}:
	default:
	}
}

type Estado struct {
	Servidor    string `json:"servidor"`
	NoAr        bool   `json:"no_ar"`
	Frios       int64  `json:"porao_arquivos"`
	FriosTam    int64  `json:"porao_bytes"`
	PoraoLivre  int64  `json:"porao_livre"`
	PoraoTotal  int64  `json:"porao_total"`
	Livre       int64  `json:"livre"`
	Total       int64  `json:"total"`
	Corrompidos int64  `json:"leituras_corrompidas"`
	Perdidos    int64  `json:"sem_copia_boa"`
	Presas      int64  `json:"recusados_pela_trava"`
	Reparo      int64  `json:"ultimo_reparo"`
	Distribuido bool   `json:"distribuido"` // a última mudança de servidores terminou; falta em servidor desatualizado
	Hora        int64  `json:"hora"`
	Config      string `json:"config"`
	Erro        string `json:"erro,omitempty"`
	Versiona    bool   `json:"versiona"` // entende versionamento; falta em servidor desatualizado
	Trava       bool   `json:"trava"`    // entende a trava de objetos
}

func (c *Cluster) config() string {
	var u []string
	for _, n := range c.nos {
		u = append(u, n.url)
	}
	sort.Strings(u)
	return sha256hex([]byte(fmt.Sprint(u, c.copias)))[:12]
}

func (c *Cluster) estadoLocal() Estado {
	l, t := c.arm.disco()
	e := Estado{}
	if c.arm.p.dir != "" {
		e.Frios, e.FriosTam = c.arm.friosCache()
		e.PoraoLivre, e.PoraoTotal = discoDe(c.arm.p.dir)
	}
	return Estado{Frios: e.Frios, FriosTam: e.FriosTam, PoraoLivre: e.PoraoLivre, PoraoTotal: e.PoraoTotal, Servidor: c.eu.url, NoAr: true, Livre: l, Total: t, Corrompidos: c.corrompidos.Load(), Perdidos: c.perdidos.Load(), Presas: c.presas.Load(), Reparo: c.ultReparo.Load(), Distribuido: c.distribuido.Load(), Hora: time.Now().UnixMilli(), Config: c.config(), Versiona: true, Trava: true}
}

func (c *Cluster) estados(ctx context.Context) []Estado {
	r := make([]Estado, len(c.nos))
	var wg sync.WaitGroup
	for i, n := range c.nos {
		if n.local {
			r[i] = c.estadoLocal()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			if err := c.pedirJSON(ctx, n, "GET", "/i/estado", nil, nil, &r[i]); err != nil {
				r[i] = Estado{Servidor: n.url, Erro: err.Error()}
				return
			}
			r[i].NoAr = true
			if d := time.Now().UnixMilli() - r[i].Hora; d > 5000 || d < -5000 {
				r[i].Erro = "relógio diferente; ative o NTP"
			}
			if r[i].Config != c.config() {
				r[i].Erro = "PAIOL_SERVIDORES ou PAIOL_COPIAS diferente deste servidor"
			}
		}()
	}
	wg.Wait()
	return r
}

func (c *Cluster) saudavel(ctx context.Context) bool {
	fora := 0
	for _, e := range c.estados(ctx) {
		if !e.NoAr {
			fora++
		}
	}
	return fora < c.escrita() && c.copias-fora >= c.escrita()
}

// entregar confirma o registro em um servidor. Se faltar lá o conteúdo, leva
// uma cópia, de preferência a deste servidor. Confirmar primeiro evita mandar
// duas vezes o mesmo conteúdo: o vigente e a versão dele o dividem.
func (c *Cluster) entregar(ctx context.Context, n *No, m *Meta) error {
	err := c.noConfirmar(ctx, n, m)
	if m.Blob == "" || c.unico() || !ehErro(err, errSemBlob) {
		return err
	}
	levar := func(o *No) error {
		var r io.ReadCloser
		var err error
		if o.local {
			r, err = c.arm.abrirBlob(m.Blob, 0)
		} else {
			r, err = c.noLerBlob(ctx, o, m.Blob, 0)
		}
		if err != nil {
			return err
		}
		defer r.Close()
		_, _, err = c.noGravarBlob(ctx, n, m.Blob, r, m.Sha)
		return err
	}
	fontes := []*No{c.eu}
	for _, o := range c.ordem(m.B, m.K) {
		if !o.local {
			fontes = append(fontes, o)
		}
	}
	err = errNaoExiste
	perdido := true
	for _, o := range fontes {
		if o == n {
			continue
		}
		e := levar(o)
		if e == nil {
			return c.noConfirmar(ctx, n, m)
		}
		if !errors.Is(e, errNaoExiste) {
			err = e
			perdido = perdido && (ehErro(e, errCorrompido) || o.local && errors.Is(e, syscall.EIO))
		}
	}
	if perdido {
		return errPerdido
	}
	return err
}

// reparar compara as cópias locais com os outros donos e envia o que falta.
// Também muda arquivos de lugar quando a lista de servidores muda.
func (c *Cluster) reparar(ctx context.Context) (enviados int, completo bool) {
	inicio := c.distribuicoes(ctx)
	completo = true
	perdidos, presas := map[string]bool{}, map[string]bool{}
	perdeu := func(m *Meta) {
		perdidos[m.Blob] = true
		if _, ja := c.avisados.LoadOrStore(m.Blob, true); !ja {
			b, k := origem(m.B, m.K)
			slog.Error("arquivo sem nenhuma cópia boa", "balde", b, "objeto", k, "versao", m.Vid)
		}
	}
	conf := &conferente{c: c, ctx: ctx, perdeu: perdeu}
	err := c.arm.percorrer(500, func(ms []*Meta) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		pedidos := map[*No][][2]string{}
		donos := make([][]*No, len(ms))
		for i, m := range ms {
			donos[i] = c.donos(m.B, m.K)
			for _, n := range donos[i] {
				if !n.local {
					pedidos[n] = append(pedidos[n], [2]string{m.B, m.K})
				}
			}
		}
		vers := map[*No]map[[2]string]string{}
		for n, ks := range pedidos {
			var vs []string
			if err := c.pedirJSON(ctx, n, "POST", "/i/versoes", nil, ks, &vs); err != nil || len(vs) != len(ks) {
				completo = false
				continue
			}
			vers[n] = map[[2]string]string{}
			for i, k := range ks {
				vers[n][k] = vs[i]
			}
		}
		for i, m := range ms {
			velha := m.Del && time.Since(m.hora()) > vidaExclusao && c.distribuido.Load()
			todos, souDono := true, false
			for _, n := range donos[i] {
				if n.local {
					souDono = true
					continue
				}
				mapa, ok := vers[n]
				if !ok {
					todos = false
					continue
				}
				v := mapa[[2]string{m.B, m.K}]
				falta := v < m.V && !(v == "" && velha)
				var err error
				if v > m.V && m.vivo() && m.Vid == "" && m.B != bVersoes && !interno(m.B) {
					// Quem o trocou pode não tê-lo visto.
					var x *Meta
					x, err = c.noMeta(ctx, n, m.B, m.K)
					falta = m.viraNula(x)
				}
				// A V mais nova lá pode ser de uma sobra: a versão travada precisa
				// estar lá de verdade antes de sair daqui.
				prot := false
				if err == nil && !falta && v > m.V && m.vivo() && (m.B == bVersoes || m.Vid == "" && !interno(m.B)) {
					if prot, err = c.arm.temProtegida(m); err == nil && prot {
						var tem bool
						tem, err = c.temTravada(ctx, n, m)
						falta = !tem
					}
				}
				if err == nil && !falta {
					continue
				}
				if err == nil {
					if err = c.entregar(ctx, n, m); err == nil && prot {
						var tem bool
						if tem, err = c.temTravada(ctx, n, m); err == nil && !tem {
							err = errTravada
						}
					}
				}
				if ehErro(err, errTravada) {
					// Lá há outra, travada, que esta não pode trocar.
					p, e := c.arm.temProtegida(m)
					if e == nil && !p && m.vivo() && m.versaoS3() == vidNulo {
						err = c.entregar(ctx, n, m.propria())
					} else {
						// Uma exclusão recusada não segura a mudança de servidores: lá a
						// travada passa à frente dela. A travada segura, até estar lá.
						todos, completo = false, completo && e == nil && !p
						presas[m.B+"\x00"+m.K] = true
						b, k := origem(m.B, m.K)
						slog.Warn("a trava de objetos recusou um registro", "servidor", n.url, "balde", b, "objeto", k, "versao", m.versaoS3(), "exclusao", m.Del, "travada", p)
						continue
					}
				}
				if ehErro(err, errVersaoApagada) {
					continue // lá se sabe que esta versão foi apagada
				}
				if errors.Is(err, errPerdido) {
					if x, e := c.arm.meta(m.B, m.K); e == nil && x != nil && x.V == m.V {
						perdeu(m)
						todos = false
						continue
					}
				}
				if err != nil {
					// O item pode ter mudado enquanto isso; a próxima rodada resolve.
					todos, completo = false, false
					if !errors.Is(err, errNaoExiste) {
						slog.Warn("reparo falhou", "servidor", n.url, "erro", err)
					}
					continue
				}
				enviados++
			}
			// Com outra lista de servidores em algum deles, o dono pode ainda ser este.
			if todos && (velha || !souDono && inicio != nil) {
				c.arm.descartar(m.B, m.K, m.V)
			}
		}
		return conf.ver(ms)
	})
	if err == nil {
		err = conf.fechar()
	}
	if err == nil {
		c.perdidos.Store(int64(len(perdidos)))
		c.presas.Store(int64(len(presas)))
	}
	if err != nil {
		slog.Warn("reparo interrompido", "erro", err)
		return enviados, false
	}
	if completo = completo && !conf.falhou; completo {
		c.ultReparo.Store(time.Now().UnixMilli())
		c.terminarVolta(ctx, inicio)
	}
	return
}

// curar troca a cópia local danificada por uma boa de outro servidor. O
// SHA-256 é conferido antes da troca; sem cópia boa, nada é mexido.
func (c *Cluster) curar(ctx context.Context, m *Meta) bool {
	for _, n := range c.ordem(m.B, m.K) {
		if n.local {
			continue
		}
		r, err := c.noLerBlob(ctx, n, m.Blob, 0)
		if err != nil {
			continue
		}
		_, _, err = c.arm.gravarBlob(m.Blob, r, m.Sha)
		r.Close()
		if err == nil {
			c.arm.trocarCopia(m.Blob)
		}
		if err == nil {
			return true
		}
	}
	return false
}

// vistoriar relê todos os arquivos locais, confere o SHA-256 e troca os
// danificados por uma cópia boa de outro servidor.
func (c *Cluster) vistoriar(ctx context.Context) (ruins, curados int) {
	c.arm.percorrer(200, func(ms []*Meta) error {
		for _, m := range ms {
			if m.Blob == "" {
				continue
			}
			if d, err := c.arm.donoDoBlob(m.Blob); err == nil && d != nil && (d.B != m.B || d.K != m.K) {
				continue // conteúdo dividido com a versão, que é quem o confere
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			h := sha256.New()
			f, err := c.arm.abrirBlob(m.Blob, 0)
			if err == nil {
				_, err = c.arm.copiarManso(h, f)
				f.Close()
			}
			if err == nil && hex.EncodeToString(h.Sum(nil)) == m.Sha {
				continue
			}
			if x, _ := c.arm.meta(m.B, m.K); x == nil || x.V != m.V {
				continue // foi trocado ou apagado durante a vistoria
			}
			ruins++
			curou := c.curar(ctx, m)
			if curou {
				curados++
			}
			b, k := origem(m.B, m.K)
			slog.Error("arquivo danificado no disco", "balde", b, "objeto", k, "recuperado", curou)
		}
		return nil
	})
	return
}

func (c *Cluster) rotinas(ctx context.Context, reparoCada time.Duration) {
	bater := func() { c.arm.gravarEstado("visto", []byte(strconv.FormatInt(time.Now().Unix(), 10))) }
	bater()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Minute):
				bater()
			}
		}
	}()
	go func() { // vistoria semanal
		for {
			ult, _ := strconv.ParseInt(string(c.arm.estado("vistoria")), 10, 64)
			if time.Since(time.Unix(ult, 0)) > 7*24*time.Hour {
				if ult > 0 {
					ruins, cur := c.vistoriar(ctx)
					slog.Info("vistoria terminada", "danificados", ruins, "recuperados", cur)
				}
				if ctx.Err() == nil {
					c.arm.gravarEstado("vistoria", []byte(strconv.FormatInt(time.Now().Unix(), 10)))
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Hour):
			}
		}
	}()
	go func() { // limpeza
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Hour):
			}
			c.limparEnvios(ctx)
			if n := c.arm.limparOrfaos(); n > 0 {
				slog.Info("arquivos sem uso removidos", "quantidade", n)
			}
		}
	}()
	if c.unico() {
		return
	}
	go c.esperarDistribuicao(ctx, min(reparoCada, 20*time.Second))
	go func() {
		espera := min(reparoCada, 20*time.Second)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(espera):
			case <-c.reparo:
				select {
				case <-ctx.Done():
					return
				case <-time.After(min(reparoCada, 30*time.Second)):
				}
			}
			n, ok := c.reparar(ctx)
			if n > 0 {
				slog.Info("reparo", "copias_enviadas", n, "completo", ok)
			}
			espera = reparoCada
		}
	}()
}

// limparEnvios cancela envios em partes abandonados há mais de 7 dias.
func (c *Cluster) limparEnvios(ctx context.Context) {
	for _, x := range []struct {
		b string
		d time.Duration
	}{{bEnvios, 7 * 24 * time.Hour}, {bPartes, 8 * 24 * time.Hour}} {
		desde := ""
		for {
			ms, fim, err := c.arm.listar(x.b, "", desde, 500)
			if err != nil {
				return
			}
			for _, m := range ms {
				if !m.Del && time.Since(m.hora()) > x.d {
					c.apagar(ctx, m.B, m.K)
				}
				desde = m.K + "\x00"
			}
			if fim {
				break
			}
		}
	}
}
