// Paiol: armazenamento de arquivos compatível com a API do Amazon S3.
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
)

var versao = "0.1.1"

type Config struct {
	Dados, Porta, Acesso, Segredo, Regiao, Dominio string
	TLSCert, TLSChave                              string
	Mestra                                         []byte
	Servidores                                     []string
	Eu, PortaInterna                               string
	Copias, MaxPedidos                             int
	AdminRemoto                                    bool
	MinLivre                                       int64
	Reparo                                         time.Duration
}

func amb(nome, padrao string) string {
	// NOME_ARQUIVO permite usar segredos do Docker em vez de variáveis.
	if p := os.Getenv(nome + "_ARQUIVO"); p != "" {
		b, err := os.ReadFile(p)
		if err != nil {
			log.Fatalf("%s_ARQUIVO: %v", nome, err)
		}
		return strings.TrimSpace(string(b))
	}
	if v := strings.TrimSpace(os.Getenv(nome)); v != "" {
		return v
	}
	return padrao
}

func lerConfig() (*Config, error) {
	c := &Config{
		Dados: amb("PAIOL_DADOS", "/dados"), Porta: amb("PAIOL_PORTA", ":9000"),
		Acesso: amb("PAIOL_ACESSO", ""), Segredo: amb("PAIOL_SEGREDO", ""),
		Regiao: amb("PAIOL_REGIAO", "us-east-1"), Dominio: strings.ToLower(amb("PAIOL_DOMINIO", "")),
		TLSCert: amb("PAIOL_TLS_CERT", ""), TLSChave: amb("PAIOL_TLS_CHAVE", ""),
		PortaInterna: amb("PAIOL_PORTA_INTERNA", ":9001"), Eu: amb("PAIOL_ESTE_SERVIDOR", ""),
	}
	c.AdminRemoto = amb("PAIOL_ADMIN_REMOTO", "") == "sim"
	var err error
	if len(c.Acesso) < 3 || strings.Contains(c.Acesso, "/") {
		return nil, errors.New("defina PAIOL_ACESSO (use: paiol gerar-config)")
	}
	if len(c.Segredo) < 24 {
		return nil, errors.New("PAIOL_SEGREDO precisa ter ao menos 24 caracteres (use: paiol gerar-config)")
	}
	if c.Mestra, err = hex.DecodeString(amb("PAIOL_CHAVE_MESTRA", "")); err != nil || len(c.Mestra) != 32 {
		return nil, errors.New("PAIOL_CHAVE_MESTRA precisa ter 64 caracteres hexadecimais (use: paiol gerar-config)")
	}
	num := func(nome, padrao string) int {
		n, e := strconv.Atoi(amb(nome, padrao))
		if e != nil || n < 0 {
			err = fmt.Errorf("%s inválido", nome)
		}
		return n
	}
	c.MaxPedidos = max(num("PAIOL_MAX_PEDIDOS", "1000"), 1)
	c.MinLivre = int64(num("PAIOL_MIN_LIVRE_MB", "1024")) << 20
	c.Reparo = time.Duration(max(num("PAIOL_REPARO_SEGUNDOS", "600"), 1)) * time.Second
	for _, u := range strings.Split(amb("PAIOL_SERVIDORES", ""), ",") {
		if u = strings.TrimRight(strings.TrimSpace(u), "/"); u != "" {
			if x, e := url.Parse(u); e != nil || x.Host == "" || (x.Scheme != "http" && x.Scheme != "https") {
				return nil, fmt.Errorf("endereço inválido em PAIOL_SERVIDORES: %q", u)
			}
			c.Servidores = append(c.Servidores, u)
		}
	}
	if len(c.Servidores) == 0 {
		c.Servidores, c.Eu = []string{"local"}, "local"
	}
	c.Eu = strings.TrimRight(c.Eu, "/")
	vistos, achou := map[string]bool{}, false
	for _, u := range c.Servidores {
		if vistos[u] {
			return nil, fmt.Errorf("servidor repetido: %s", u)
		}
		vistos[u] = true
		achou = achou || u == c.Eu
	}
	if !achou {
		return nil, errors.New("PAIOL_ESTE_SERVIDOR precisa ser igual a um dos endereços de PAIOL_SERVIDORES")
	}
	c.Copias = num("PAIOL_COPIAS", strconv.Itoa(min(3, len(c.Servidores))))
	if err != nil {
		return nil, err
	}
	if c.Copias < 1 || c.Copias > len(c.Servidores) {
		return nil, fmt.Errorf("PAIOL_COPIAS deve ficar entre 1 e %d (número de servidores)", len(c.Servidores))
	}
	return c, nil
}

func montar(cfg *Config) (*Servidor, error) {
	arm, err := abrirArmazem(cfg.Dados, cfg.MinLivre, len(cfg.Servidores) == 1)
	if err != nil {
		return nil, err
	}
	falha := func(err error) (*Servidor, error) { arm.db.Close(); return nil, err }
	prova := derivar(cfg.Mestra, "prova")
	if v := arm.estado("prova"); len(v) == 0 {
		if err := arm.gravarEstado("prova", prova); err != nil {
			return falha(err)
		}
	} else if !hmac.Equal(v, prova) {
		return falha(errors.New("PAIOL_CHAVE_MESTRA diferente da que criou estes dados; use a original"))
	}
	if v, _ := strconv.ParseInt(string(arm.estado("visto")), 10, 64); v > 0 && len(cfg.Servidores) > 1 {
		if fora := time.Since(time.Unix(v, 0)); fora > vidaExclusao-24*time.Hour {
			return falha(fmt.Errorf("este servidor ficou %d dias fora do ar e poderia ressuscitar arquivos apagados. Esvazie a pasta %s e inicie de novo: os outros servidores vão recriar as cópias", int(fora.Hours()/24), cfg.Dados))
		}
	}
	return novoServidor(cfg, novoCluster(cfg.Servidores, cfg.Eu, cfg.Copias, arm, cfg.Mestra)), nil
}

func servir() error {
	cfg, err := lerConfig()
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	s, err := montar(cfg)
	if err != nil {
		return err
	}
	defer s.c.arm.db.Close()
	ctx, parar := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer parar()

	erros := make(chan error, 2)
	var srvs []*http.Server
	subir := func(end string, h http.Handler, tls bool) error {
		l, err := net.Listen("tcp", end)
		if err != nil {
			return err
		}
		srv := &http.Server{Handler: h, ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 120 * time.Second, MaxHeaderBytes: 64 << 10,
			ErrorLog: slog.NewLogLogger(slog.Default().Handler(), slog.LevelDebug)}
		srvs = append(srvs, srv)
		go func() {
			if tls {
				erros <- srv.ServeTLS(l, cfg.TLSCert, cfg.TLSChave)
			} else {
				erros <- srv.Serve(l)
			}
		}()
		return nil
	}
	if err := subir(cfg.Porta, s, cfg.TLSCert != ""); err != nil {
		return err
	}
	if !s.c.unico() {
		tls := strings.HasPrefix(cfg.Eu, "https://")
		if tls && cfg.TLSCert == "" {
			return errors.New("endereço https em PAIOL_SERVIDORES exige PAIOL_TLS_CERT e PAIOL_TLS_CHAVE")
		}
		if err := subir(cfg.PortaInterna, s.c.manipuladorInterno(), tls); err != nil {
			return err
		}
	}
	s.c.rotinas(ctx, cfg.Reparo)
	slog.Info("Paiol no ar", "versao", versao, "porta", cfg.Porta, "servidores", len(cfg.Servidores), "copias", cfg.Copias)
	select {
	case err := <-erros:
		return err
	case <-ctx.Done():
	}
	slog.Info("encerrando")
	fim, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	for _, x := range srvs {
		x.Shutdown(fim)
	}
	return nil
}

// ---------- administração ----------

type pedidoAdmin struct {
	Acao   string   `json:"acao"`
	Nome   string   `json:"nome,omitempty"`
	ID     string   `json:"id,omitempty"`
	Baldes []string `json:"baldes,omitempty"`
	Nivel  string   `json:"nivel,omitempty"`
}

type infoChave struct {
	ID      string   `json:"id"`
	Nome    string   `json:"nome"`
	Baldes  []string `json:"baldes"`
	Nivel   string   `json:"nivel"`
	Segredo string   `json:"segredo,omitempty"`
}

type infoBalde struct {
	Nome    string `json:"nome"`
	Publico bool   `json:"publico"`
	Criado  int64  `json:"criado"`
}

func novaCredencial() (id, seg string) {
	id = "PAIOL" + base32.StdEncoding.EncodeToString(aleatorio(10))[:15]
	return id, hexAleatorio(24)
}

// daPropriaMaquina diz se o pedido veio direto da linha de comando local, sem
// passar por um proxy. Assim, a senha vazada não basta para criar chaves.
func daPropriaMaquina(r *http.Request) bool {
	h, _, err := net.SplitHostPort(r.RemoteAddr)
	ip := net.ParseIP(h)
	return err == nil && ip != nil && ip.IsLoopback() && r.Header.Get("X-Forwarded-For") == "" && r.Header.Get("Forwarded") == "" && r.Header.Get("Via") == ""
}

func (s *Servidor) admin(w http.ResponseWriter, r *http.Request, as *ctxAssin) error {
	b, err := lerPequeno(r, as, 1<<20)
	if err != nil {
		return err
	}
	var p pedidoAdmin
	if json.Unmarshal(b, &p) != nil {
		return ePedido
	}
	ctx := r.Context()
	var res any = map[string]bool{"ok": true}
	switch p.Acao {
	case "chave-criar":
		if p.Nivel != "leitura" && p.Nivel != "escrita" || len(p.Baldes) == 0 {
			return eArgumento
		}
		for _, x := range p.Baldes {
			if _, err := path.Match(x, "x"); err != nil || x == "" {
				return eArgumento
			}
		}
		id, seg := novaCredencial()
		k := Chave{ID: id, Nome: p.Nome, Segredo: embrulhar(s.kekChaves, []byte(seg), "chave\x00"+id), Baldes: p.Baldes, Nivel: p.Nivel, Criada: time.Now().UnixMilli()}
		if err := s.c.gravarRegistro(ctx, bChaves, id, k, nil); err != nil {
			return err
		}
		res = infoChave{id, p.Nome, p.Baldes, p.Nivel, seg}
	case "chave-listar":
		l := []infoChave{}
		err = s.c.listar(ctx, bChaves, "", "", func(m *Meta) (string, bool) {
			var k Chave
			if json.Unmarshal(m.Dados, &k) == nil {
				l = append(l, infoChave{k.ID, k.Nome, k.Baldes, k.Nivel, ""})
			}
			return "", false
		})
		res = l
	case "chave-remover":
		if _, err = s.c.ler(ctx, bChaves, p.ID); err == nil {
			err = s.c.apagar(ctx, bChaves, p.ID)
		} else if errors.Is(err, errNaoExiste) {
			err = eChaveInvalida
		}
		s.chaves.tirar(p.ID)
	case "balde-criar":
		err = s.criarBaldeNome(ctx, p.Nome)
	case "balde-remover":
		err = s.removerBalde(ctx, p.Nome)
	case "balde-publico", "balde-privado":
		err = s.mudarBalde(ctx, p.Nome, func(b *Balde) { b.Publico = p.Acao == "balde-publico" }, nil, 0)
	case "balde-listar":
		l := []infoBalde{}
		err = s.c.listar(ctx, bBaldes, "", "", func(m *Meta) (string, bool) {
			var b Balde
			if json.Unmarshal(m.Dados, &b) == nil {
				l = append(l, infoBalde{m.K, b.Publico, b.Criado})
			}
			return "", false
		})
		res = l
	case "estado":
		res = s.c.estados(ctx)
	default:
		return ePedido
	}
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	return json.NewEncoder(w).Encode(res)
}

func enderecoLocal() string {
	esq := "http"
	if amb("PAIOL_TLS_CERT", "") != "" {
		esq = "https"
	}
	_, porta, err := net.SplitHostPort(amb("PAIOL_PORTA", ":9000"))
	if err != nil {
		porta = "9000"
	}
	return amb("PAIOL_URL", esq+"://127.0.0.1:"+porta)
}

func chamar(p pedidoAdmin, res any) error {
	b, _ := json.Marshal(p)
	r, err := http.NewRequest("POST", enderecoLocal()+"/_paiol/admin", bytes.NewReader(b))
	if err != nil {
		return err
	}
	assinarPedido(r, b, amb("PAIOL_ACESSO", ""), amb("PAIOL_SEGREDO", ""), "us-east-1")
	resp, err := (&http.Client{Timeout: 60 * time.Second}).Do(r)
	if err != nil {
		return fmt.Errorf("não consegui falar com o Paiol: %w", err)
	}
	defer resp.Body.Close()
	corpo, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		m := string(corpo)
		if _, x, ok := strings.Cut(m, "<Message>"); ok {
			m, _, _ = strings.Cut(x, "</Message>")
		}
		return errors.New(m)
	}
	if res == nil {
		return nil
	}
	return json.Unmarshal(corpo, res)
}

const ajuda = `Paiol - armazenamento de arquivos compatível com S3

  paiol servir                          inicia o servidor
  paiol gerar-config                    gera credenciais e chave mestra
  paiol estado                          mostra servidores e espaço em disco

  paiol balde criar NOME
  paiol balde listar
  paiol balde publico NOME              qualquer um com o link pode ler
  paiol balde privado NOME
  paiol balde remover NOME              só se estiver vazio

  paiol chave criar --nome APP --baldes fotos,site-* --nivel leitura|escrita
  paiol chave listar
  paiol chave remover ID
`

func comando(args []string) error {
	arg := func(i int) string {
		if i < len(args) {
			return args[i]
		}
		return ""
	}
	tab := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	defer tab.Flush()
	switch arg(0) + " " + arg(1) {
	case "servir ":
		return servir()
	case "versao ":
		fmt.Println(versao)
	case "gerar-config ":
		id, seg := novaCredencial()
		fmt.Printf("PAIOL_ACESSO=%s\nPAIOL_SEGREDO=%s\nPAIOL_CHAVE_MESTRA=%s\n", id, seg, hexAleatorio(32))
	case "saude ":
		resp, err := (&http.Client{Timeout: 8 * time.Second}).Get(enderecoLocal() + "/_paiol/saude")
		if err != nil {
			return err
		}
		if resp.StatusCode != 200 {
			return errors.New("indisponível")
		}
		fmt.Println("ok")
	case "estado ":
		var es []Estado
		if err := chamar(pedidoAdmin{Acao: "estado"}, &es); err != nil {
			return err
		}
		fmt.Fprintln(tab, "SERVIDOR\tNO AR\tLIVRE\tTOTAL\tOBSERVAÇÃO")
		for _, e := range es {
			obs, ar := e.Erro, "não"
			if e.NoAr {
				ar = "sim"
			}
			if e.Corrompidos > 0 {
				obs += fmt.Sprintf(" %d leituras com cópia danificada", e.Corrompidos)
			}
			fmt.Fprintf(tab, "%s\t%s\t%.1f GB\t%.1f GB\t%s\n", e.Servidor, ar, float64(e.Livre)/1e9, float64(e.Total)/1e9, obs)
		}
	case "balde listar":
		var bs []infoBalde
		if err := chamar(pedidoAdmin{Acao: "balde-listar"}, &bs); err != nil {
			return err
		}
		fmt.Fprintln(tab, "BALDE\tACESSO\tCRIADO")
		for _, b := range bs {
			a := "privado"
			if b.Publico {
				a = "PÚBLICO"
			}
			fmt.Fprintf(tab, "%s\t%s\t%s\n", b.Nome, a, time.UnixMilli(b.Criado).Format("02/01/2006"))
		}
	case "balde criar", "balde publico", "balde privado", "balde remover":
		if arg(2) == "" {
			return errors.New("informe o nome do balde")
		}
		if err := chamar(pedidoAdmin{Acao: "balde-" + arg(1), Nome: arg(2)}, nil); err != nil {
			return err
		}
		fmt.Println("Pronto.")
	case "chave criar":
		fs := flag.NewFlagSet("chave criar", flag.ExitOnError)
		nome := fs.String("nome", "", "para que serve esta chave")
		baldes := fs.String("baldes", "", "baldes separados por vírgula (aceita *)")
		nivel := fs.String("nivel", "leitura", "leitura ou escrita")
		fs.Parse(args[2:])
		if *baldes == "" {
			return errors.New("informe --baldes")
		}
		var k infoChave
		if err := chamar(pedidoAdmin{Acao: "chave-criar", Nome: *nome, Baldes: strings.Split(*baldes, ","), Nivel: *nivel}, &k); err != nil {
			return err
		}
		fmt.Printf("Acesso:  %s\nSegredo: %s\n\nGuarde o segredo agora: ele não será mostrado de novo.\n", k.ID, k.Segredo)
	case "chave listar":
		var ks []infoChave
		if err := chamar(pedidoAdmin{Acao: "chave-listar"}, &ks); err != nil {
			return err
		}
		fmt.Fprintln(tab, "ID\tNOME\tNÍVEL\tBALDES")
		for _, k := range ks {
			fmt.Fprintf(tab, "%s\t%s\t%s\t%s\n", k.ID, k.Nome, k.Nivel, strings.Join(k.Baldes, ","))
		}
	case "chave remover":
		if err := chamar(pedidoAdmin{Acao: "chave-remover", ID: arg(2)}, nil); err != nil {
			return err
		}
		fmt.Println("Pronto. Em até 5 segundos a chave deixa de funcionar em todos os servidores.")
	default:
		fmt.Print(ajuda)
		if arg(0) != "" && arg(0) != "ajuda" {
			os.Exit(2)
		}
	}
	return nil
}

func main() {
	if err := comando(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "erro:", err)
		os.Exit(1)
	}
}
