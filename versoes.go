package main

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Versionamento. O registro (balde, chave) continua sendo o objeto vigente. O
// balde interno _versoes guarda todas as versões, inclusive a vigente e os
// marcadores de exclusão, com a chave "balde\x00chave\x00versão".

const (
	bVersoes = "_versoes"

	versAtivo    = "Enabled"
	versSuspenso = "Suspended"

	// vidNulo é a versão gravada com o versionamento suspenso ou antes dele.
	vidNulo = "null"
)

var (
	errVersaoApagada = errors.New("versão já apagada")

	reVid = regexp.MustCompile(`^(null|[0-9a-f]{32})$`)
)

func interno(balde string) bool { return strings.HasPrefix(balde, "_") }

func chaveVersao(b, k, vid string) string { return b + "\x00" + k + "\x00" + vid }

// origem traduz a chave de uma versão para o objeto a que ela pertence. Vale
// para tudo o que depende do nome: servidores donos, chave de cifra e Porão.
func origem(b, k string) (string, string) {
	if b != bVersoes && b != bTravas {
		return b, k
	}
	b, k, _ = strings.Cut(k, "\x00")
	if i := strings.LastIndexByte(k, 0); i >= 0 {
		k = k[:i]
	}
	return b, k
}

// vivo diz se há registro e ele não é uma exclusão definitiva. Um marcador é vivo.
func (m *Meta) vivo() bool { return m != nil && !m.Del }

// versaoS3 é o id da versão como o cliente o vê.
func (m *Meta) versaoS3() string {
	if m.Vid == "" {
		return vidNulo
	}
	return m.Vid
}

// seq ordena as versões de um objeto. O vigente é sempre a de maior seq.
func (m *Meta) seq() int64 {
	if m.Seq != 0 {
		return m.Seq
	}
	return nanosDe(m.V)
}

// viraNula diz se m, de antes do versionamento, deve ficar como a versão "null"
// quando novo toma o lugar dele. Um novo sem Vid é outra gravação sem versões, e
// apaga m de verdade; menos a exclusão que vem de uma versão apagada ("~~").
func (m *Meta) viraNula(novo *Meta) bool {
	return m.vivo() && m.Vid == "" && m.B != bVersoes && novo != nil && novo.V > m.V &&
		(novo.Vid != "" && novo.Vid != vidNulo || novo.deTroca())
}

// deTroca diz se m é a exclusão que ficou no lugar da última versão.
func (m *Meta) deTroca() bool { return m.Del && m.Vid == "" && strings.Contains(m.V, "~~") }

// numerar dá a m a identidade de versão, a partir da V já escolhida.
func (m *Meta) numerar(estado string) {
	m.Seq, m.Vid = nanosDe(m.V), vidNulo
	if estado == versAtivo {
		m.Vid = novoVid(m.Seq)
	}
}

// comoVersao devolve a cópia de m que vai para _versoes.
func (m *Meta) comoVersao() *Meta {
	r := *m
	b, k := origem(m.B, m.K)
	r.Vid, r.Seq = m.versaoS3(), m.seq()
	r.B, r.K = bVersoes, chaveVersao(b, k, r.Vid)
	if r.VCop != "" {
		r.V, r.VCop = r.VCop, ""
	}
	return &r
}

// comoObjeto devolve uma cópia de m com o balde e a chave do objeto.
func (m *Meta) comoObjeto() *Meta {
	r := *m
	r.B, r.K = origem(m.B, m.K)
	return &r
}

// novoVid põe as versões mais novas primeiro na ordem do índice, que é a ordem
// em que o S3 as lista.
func novoVid(seq int64) string { return inicioVid(seq) + hexAleatorio(8) }

func inicioVid(seq int64) string { return fmt.Sprintf("%016x", ^uint64(seq)) }

func seqDoVid(vid string) int64 {
	n, _ := strconv.ParseUint(vid[:16], 16, 64)
	return int64(^n)
}

func nanosDe(v string) int64 {
	n, _ := strconv.ParseInt(strings.SplitN(v, "-", 2)[0], 10, 64)
	return n
}

// Uma V nova é "nanos-aleatório". As que derivam de outra acrescentam um
// sufixo e ficam entre ela e qualquer gravação nova: um ajuste ("~") ou uma
// troca ("~~") nunca desfaz uma gravação que chegou ao mesmo tempo. E a troca
// vence todos os ajustes: mudar uma versão não a ressuscita.

// versaoAjuste é a V de uma mudança sem conteúdo novo (veja ajustar).
func versaoAjuste(v string) string {
	i := strings.LastIndexByte(v, '~')
	if i < 0 || v[i-1] == '~' {
		return sufixo(v, "~", 0)
	}
	return sufixo(v[:i], "~", contador(v[i+1:]))
}

// versaoTroca é a V de uma exclusão definitiva, ou do vigente que muda por causa dela.
func versaoTroca(v string) string {
	if i := strings.LastIndex(v, "~~"); i >= 0 {
		return sufixo(v[:i], "~~", contador(v[i+2:]))
	}
	base, _, _ := strings.Cut(v, "~")
	return sufixo(base, "~~", 0)
}

func contador(s string) int {
	n, _ := strconv.Atoi(strings.SplitN(s, "-", 2)[0])
	return n
}

func sufixo(base, sep string, n int) string {
	return fmt.Sprintf("%s%s%06d-%s", base, sep, n+1, hexAleatorio(4))
}

// ---------- operações ----------

func (c *Cluster) estadoVersoes(ctx context.Context, balde string) (string, error) {
	if c.versiona == nil || interno(balde) {
		return "", nil
	}
	return c.versiona(ctx, balde, false)
}

// estadoVersoesAgora não usa o que este servidor lembra do balde.
func (c *Cluster) estadoVersoesAgora(ctx context.Context, balde string) (string, error) {
	if c.versiona == nil || interno(balde) {
		return "", nil
	}
	return c.versiona(ctx, balde, true)
}

// lerVersao devolve uma versão, que pode ser um marcador, ou errNaoExiste.
func (c *Cluster) lerVersao(ctx context.Context, b, k, vid string) (*Meta, error) {
	if vid == vidNulo {
		// Objeto de antes do versionamento: ainda não tem cópia em _versoes.
		if m, err := c.registro(ctx, b, k); err != nil {
			return nil, err
		} else if m.vivo() && m.Vid == "" {
			return m, nil
		}
	}
	var m *Meta
	var err error
	if vid == vidNulo {
		m, err = c.nula(ctx, b, k)
	} else {
		m, err = c.registro(ctx, bVersoes, chaveVersao(b, k, vid))
	}
	if err != nil {
		return nil, err
	}
	if !m.vivo() {
		return nil, errNaoExiste
	}
	return m.comoObjeto(), nil
}

// reservar escolhe já o número da versão, para poder informá-lo antes do fim
// de uma gravação demorada. Quem gravar no meio-tempo é mais novo, e vence.
func (c *Cluster) reservar(ctx context.Context, m *Meta) error {
	est, err := c.estadoVersoes(ctx, m.B)
	if err != nil {
		return err
	}
	switch est {
	case versSuspenso:
		m.Vid = vidNulo
	case versAtivo:
		ant, err := c.registro(ctx, m.B, m.K)
		if err != nil && !errors.Is(err, errMudanca) {
			return err
		}
		m.V = proximaVersao(ant)
		m.numerar(est)
	}
	return nil
}

// ajustar muda um registro sem mudar o conteúdo: f altera a cópia recebida e
// pode ser chamada mais de uma vez. vid vazio é o objeto vigente. Uma gravação
// nova sempre vence o ajuste.
func (c *Cluster) ajustar(ctx context.Context, b, k, vid string, f func(*Meta) error) (*Meta, error) {
	ctx = context.WithoutCancel(ctx)
	if c.unico() {
		t := c.trava(b, k)
		t.Lock()
		defer t.Unlock()
	}
	for range 10 {
		vig, err := c.registro(ctx, b, k)
		if err != nil {
			return nil, err
		}
		id := vid
		if id == "" {
			if !vig.vivo() || vig.Marca {
				return nil, errNaoExiste
			}
			id = vig.versaoS3()
		}
		ehVigente := vig.vivo() && vig.versaoS3() == id
		m := vig
		if !ehVigente || vig.Vid != "" {
			if m, err = c.lerVersao(ctx, b, k, id); err != nil {
				return nil, err
			}
		}
		if ehVigente && m.seq() != vig.seq() {
			continue // a "null" foi trocada entre as duas leituras
		}
		novo := *m
		if err := f(&novo); err != nil {
			return nil, err
		}
		if err = c.espalharAjuste(ctx, vig, m, &novo, ehVigente); err == nil {
			return &novo, nil
		}
		// Se o conteúdo lido foi trocado ou apagado no meio do caminho, nenhum
		// servidor o tem mais: vale tentar de novo com o que ficou no lugar.
		x, e := c.lerVersao(ctx, b, k, id)
		if c.unico() || e == nil && x.seq() == m.seq() || e != nil && !errors.Is(e, errNaoExiste) {
			return nil, err
		}
	}
	return nil, errQuorum
}

// espalharAjuste publica novo, a mudança feita em m, e confere que o vigente e
// a cópia dele em _versoes ficaram iguais.
func (c *Cluster) espalharAjuste(ctx context.Context, vig, m, novo *Meta, ehVigente bool) error {
	b, k := m.B, m.K
	novo.V, novo.VCop = versaoAjuste(m.V), ""
	if m.Vid == "" && !c.unico() {
		est, err := c.estadoVersoesAgora(ctx, b)
		if err != nil {
			return err
		}
		if est != "" {
			// Outro servidor pode estar gravando por cima, e já ter lido este
			// objeto sem o ajuste para fazer dele a versão "null". O ajuste vai
			// também para lá, depois de o original estar a salvo na maioria.
			if err := c.espalhar(ctx, m.comoVersao(), c.donos(b, k)); err != nil {
				return err
			}
			novo.Vid, novo.Seq = vidNulo, m.seq()
		}
	}
	pub := novo
	if !ehVigente {
		pub = novo.comoVersao()
	} else if vig.V != m.V {
		novo.V, novo.VCop = versaoAjuste(vig.V), novo.V
	}
	if err := c.espalhar(ctx, pub, c.donos(b, k)); err != nil || c.unico() || novo.Vid == "" {
		return err
	}
	// Outro ajuste simultâneo pode ter vencido em só um dos dois registros, e
	// esta versão pode ter acabado de virar a vigente. Vale o que ficou na cópia.
	vig, err := c.registro(ctx, b, k)
	if err != nil || !vig.vivo() || vig.Vid != novo.Vid {
		return err
	}
	cop, err := c.registro(ctx, bVersoes, chaveVersao(b, k, novo.Vid))
	if err != nil || !vig.perdeuAjuste(cop) {
		return err
	}
	return c.acertarVigente(ctx, b, k, "")
}

// perdeuAjuste diz se a cópia do vigente em _versoes tem um ajuste que falta nele.
func (m *Meta) perdeuAjuste(cop *Meta) bool {
	return cop.vivo() && m.Vid != "" && m.Vid == cop.Vid && m.seq() == cop.seq() && cop.V > m.comoVersao().V
}

// excluirVersao apaga uma versão de vez. É o único caminho para isso: o que
// puder impedir uma exclusão definitiva deve ser conferido aqui. cond, se
// houver, recebe a versão antes de ela ser apagada. Devolve a versão apagada,
// ou nil se ela já não existia. Se a versão estiver travada, devolve eTravado.
func (c *Cluster) excluirVersao(ctx context.Context, b, k, vid string, cond func(*Meta) error) (*Meta, error) {
	return c.excluirVersaoFurando(ctx, b, k, vid, false, cond)
}

// excluirVersaoFurando é excluirVersao com a opção de passar por cima de uma
// retenção GOVERNANCE, só para o administrador que pediu isso.
func (c *Cluster) excluirVersaoFurando(ctx context.Context, b, k, vid string, fura bool, cond func(*Meta) error) (*Meta, error) {
	ctx = context.WithoutCancel(ctx)
	if c.unico() {
		t := c.trava(b, k)
		t.Lock()
		defer t.Unlock()
	}
	vig, err := c.registro(ctx, b, k)
	if err != nil {
		return nil, err
	}
	m, err := c.lerVersao(ctx, b, k, vid)
	if errors.Is(err, errNaoExiste) {
		if m, err = c.versaoDaMinoria(ctx, b, k, vid); m == nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if cond != nil {
		if err := cond(m); err != nil {
			return nil, err
		}
	}
	// Antes de mexer em qualquer coisa. Daqui em diante, ninguém mais a trava.
	comTrava, err := c.autorizarExclusao(ctx, m, fura)
	if err != nil {
		return nil, err
	}
	morta := &Meta{B: bVersoes, K: chaveVersao(b, k, vid), V: versaoTroca(m.V), Vid: vid, Seq: m.seq(), Del: true, Mod: time.Now().UnixMilli()}
	if comTrava {
		if err := morta.porTrava(Trava{Apagada: true}); err != nil {
			return nil, err
		}
	}
	ehVigente := vig.vivo() && vig.versaoS3() == vid
	if c.unico() {
		somem := []*Meta{morta}
		if comTrava {
			reg, err := c.arm.meta(bTravas, morta.K)
			if err != nil {
				return nil, err
			}
			somem = append(somem, &Meta{B: bTravas, K: morta.K, V: proximaVersao(reg), Del: true})
		}
		if !ehVigente {
			return m, c.arm.confirmar(somem[0], somem[1:]...)
		}
		ant, err := c.versaoMaisNova(ctx, b, k, vid, vig.seq())
		if err != nil {
			return nil, err
		}
		// Na mesma transação: não há queda que deixe só metade feita.
		return m, c.arm.confirmar(novoVigente(b, k, ant, versaoTroca(vig.V)), somem...)
	}
	// Primeiro a anterior volta a ser a vigente, só depois esta some: uma
	// queda no meio não deixa o objeto sem conteúdo.
	if ehVigente {
		if err := c.voltarAnterior(ctx, vig); err != nil {
			return nil, err
		}
	}
	if err := c.espalhar(ctx, morta, c.donos(b, k)); err != nil {
		return nil, err
	}
	// Uma exclusão sem marca, de um servidor desatualizado, pode ter sido recusada
	// em algum servidor e posto a versão à frente desta: o reparo a traria de volta.
	for tent := 0; comTrava; tent++ {
		x := c.emTodos(ctx, bVersoes, morta.K)
		if !x.vivo() || x.seq() != morta.Seq {
			break
		}
		if tent == 10 {
			return nil, errQuorum
		}
		morta.V = versaoTroca(x.V)
		if err := c.espalhar(ctx, morta, c.donos(b, k)); err != nil {
			return nil, err
		}
	}
	if comTrava { // só agora: com a exclusão na maioria, quem travar a encontra
		c.esquecerTrava(ctx, morta.K, func(t *Trava) bool { return t.Apagada && t.Seq == morta.Seq })
	}
	// Outro servidor pode ter posto esta versão como vigente no meio do
	// caminho. Se o vigente está de pé, basta: quem grava uma versão mais nova
	// confere, depois de gravar, se ela ficou como vigente.
	if vig, err = c.registro(ctx, b, k); err != nil {
		return nil, err
	}
	if vig.vivo() {
		morto, err := c.vigenteMorto(ctx, vig)
		if err != nil {
			return nil, err
		}
		if !morto {
			return m, nil
		}
	}
	return m, c.acertarVigente(ctx, b, k, morta.V)
}

// versaoDaMinoria procura em todos os servidores no ar uma versão que a maioria
// não conhece: a de uma gravação que não chegou a ser confirmada. Sem apagá-la
// também, o reparo a espalharia depois de o cliente ouvir que ela não existe. Se
// ela já foi apagada, garante que a maioria saiba disso.
func (c *Cluster) versaoDaMinoria(ctx context.Context, b, k, vid string) (*Meta, error) {
	if c.unico() {
		return nil, nil
	}
	if m := c.emTodos(ctx, bVersoes, chaveVersao(b, k, vid)); m != nil {
		if m.Del {
			return nil, c.espalhar(ctx, m, c.donos(b, k))
		}
		return m.comoObjeto(), nil
	}
	if vid == vidNulo { // objeto de antes do versionamento
		if m := c.emTodos(ctx, b, k); m.vivo() && m.Vid == "" {
			return m, nil
		}
	}
	return nil, nil
}

// novoVigente monta o registro do objeto a partir de uma versão, ou uma
// exclusão, se não sobrou nenhuma.
func novoVigente(b, k string, de *Meta, v string) *Meta {
	if de == nil {
		return &Meta{B: b, K: k, V: v, Del: true, Mod: time.Now().UnixMilli()}
	}
	m := de.comoObjeto()
	m.V, m.VCop = v, de.V
	return m
}

// voltarAnterior põe como vigente a versão mais nova depois de vig.
func (c *Cluster) voltarAnterior(ctx context.Context, vig *Meta) error {
	fora, v := vig.versaoS3(), vig.V
	var err error
	for range 10 {
		var ant *Meta
		if ant, err = c.versaoMaisNova(ctx, vig.B, vig.K, fora, vig.seq()); err != nil {
			return err
		}
		v = versaoTroca(v)
		err = c.espalhar(ctx, novoVigente(vig.B, vig.K, ant, v), c.donos(vig.B, vig.K))
		// A anterior pode ter sido apagada ou ajustada enquanto voltava.
		conf, e := c.versaoMaisNova(ctx, vig.B, vig.K, fora, vig.seq())
		if e != nil {
			return e
		}
		if ant == nil && conf == nil || ant != nil && conf != nil && ant.K == conf.K && ant.V == conf.V {
			return err
		}
	}
	if err == nil {
		err = errQuorum
	}
	return err
}

// vigenteMorto diz se o vigente é de uma versão que já foi apagada de vez.
func (c *Cluster) vigenteMorto(ctx context.Context, vig *Meta) (bool, error) {
	if vig.Vid == "" {
		return false, nil
	}
	x, err := c.registro(ctx, bVersoes, chaveVersao(vig.B, vig.K, vig.Vid))
	return x != nil && x.Del && vig.seq() <= x.Seq, err
}

// acertarVigente faz o vigente ser a versão viva mais nova (um marcador
// também é uma versão). Só mexe se ele faltar, for mais velho que ela, não
// tiver um ajuste dela ou for de uma versão apagada. piso é a maior V que quem chama conhece: a do acerto
// passa dela, mas perde de qualquer gravação nova.
func (c *Cluster) acertarVigente(ctx context.Context, b, k, piso string) error {
	ctx = context.WithoutCancel(ctx)
	var ult error
	for tent := range 10 {
		if tent > 0 && ult != nil {
			time.Sleep(time.Duration(tent) * 10 * time.Millisecond)
		}
		// Esta ordem importa: uma gravação que chegue entre as duas leituras
		// tem V maior e recusa o acerto.
		vig, err := c.registro(ctx, b, k)
		if err != nil {
			return err
		}
		topo, err := c.versaoMaisNova(ctx, b, k, "", 0)
		if err != nil {
			return err
		}
		if vig != nil {
			piso = max(piso, vig.V)
		}
		if vig.vivo() {
			if topo == nil || topo.seq() <= vig.seq() && !vig.perdeuAjuste(topo) {
				if morto, err := c.vigenteMorto(ctx, vig); err != nil || !morto {
					return err
				}
			}
		} else if topo == nil {
			return nil
		}
		if topo != nil {
			piso = max(piso, topo.V)
		}
		piso = versaoTroca(piso)
		ult = c.espalhar(ctx, novoVigente(b, k, topo, piso), c.donos(b, k))
	}
	if ult == nil {
		ult = errQuorum
	}
	return ult
}

// conferente acha, no índice deste servidor, objetos cujo vigente não é a
// versão mais nova, com o último ajuste: sobra de uma queda no meio de uma troca. Recebe os
// registros em ordem e só consulta os outros servidores se algo divergir.
type conferente struct {
	c      *Cluster
	ctx    context.Context
	b, k   string
	topo   *Meta
	falhou bool
	perdeu func(*Meta) // recebe o que não tem cópia boa
}

func (f *conferente) ver(ms []*Meta) error {
	for _, m := range ms {
		if m.B != bVersoes {
			continue
		}
		if b, k := origem(m.B, m.K); b != f.b || k != f.k {
			if err := f.fechar(); err != nil {
				return err
			}
			f.b, f.k = b, k
		}
		if !m.Del && (f.topo == nil || m.seq() > f.topo.seq()) {
			f.topo = m
		}
	}
	return nil
}

func (f *conferente) fechar() error {
	b, k, topo := f.b, f.k, f.topo
	f.b, f.k, f.topo = "", "", nil
	if b == "" {
		return nil
	}
	vig, err := f.c.arm.meta(b, k)
	if err != nil {
		return err
	}
	if topo == nil && (!vig.vivo() || vig.Vid == "") || topo != nil && vig.vivo() && vig.seq() >= topo.seq() && !vig.perdeuAjuste(topo) {
		return nil
	}
	if err := f.c.acertarVigente(f.ctx, b, k, ""); errors.Is(err, errPerdido) && topo != nil {
		f.perdeu(topo)
	} else if err != nil {
		f.falhou = true
		slog.Warn("vigente não acertado", "balde", b, "objeto", k, "erro", err)
	}
	return nil
}

// versaoMaisNova devolve o registro em _versoes da versão viva mais nova, sem
// contar "fora". Com ate diferente de zero, não procura versões mais novas que ela.
func (c *Cluster) versaoMaisNova(ctx context.Context, b, k, fora string, ate int64) (*Meta, error) {
	var r *Meta
	grupo, desde := chaveVersao(b, k, ""), ""
	if ate != 0 {
		desde = grupo + inicioVid(ate)
	}
	err := c.listarPag(ctx, bVersoes, grupo, desde, 4, func(m *Meta) (string, bool) {
		if m.Vid == fora || m.Vid == vidNulo {
			return "", false
		}
		r = m
		return "", true
	})
	if err != nil || fora == vidNulo {
		return r, err
	}
	// A "null" não segue a ordem dos nomes: compara à parte.
	n, err := c.nula(ctx, b, k)
	if err != nil {
		return nil, err
	}
	if n.vivo() && (r == nil || n.seq() > r.seq()) {
		if n, err = c.nulaTravada(ctx, b, k, n); err != nil {
			return nil, err
		}
		if r == nil || n.seq() > r.seq() {
			r = n
		}
	}
	return r, nil
}

// fluxo percorre uma listagem aos poucos, para juntar duas em ordem.
type fluxo struct {
	c                 *Cluster
	ctx               context.Context
	b, prefixo, desde string
	buf               []*Meta
	fim               bool
}

// ver devolve o próximo item, sem tirá-lo, ou nil no fim.
func (f *fluxo) ver() (*Meta, error) {
	for len(f.buf) == 0 && !f.fim {
		cheio := false
		err := f.c.listar(f.ctx, f.b, f.prefixo, f.desde, func(m *Meta) (string, bool) {
			f.buf = append(f.buf, m)
			cheio = len(f.buf) == 1000
			return "", cheio
		})
		if err != nil {
			return nil, err
		}
		if f.fim = !cheio; cheio {
			f.desde = f.buf[len(f.buf)-1].K + "\x00"
		}
	}
	if len(f.buf) == 0 {
		return nil, nil
	}
	return f.buf[0], nil
}

// pular descarta o que vem antes de "ate".
func (f *fluxo) pular(ate string) {
	for len(f.buf) > 0 && f.buf[0].K < ate {
		f.buf = f.buf[1:]
	}
	if len(f.buf) == 0 {
		f.desde = max(f.desde, ate)
	}
}

// listarVersoes chama f com as versões e os marcadores do balde: por chave e,
// em cada chave, da mais nova à mais antiga. Começa depois de (deChave, deVid).
// Com delim, cada "pasta" vira uma chamada só, com m nil. f devolve se deve parar.
func (c *Cluster) listarVersoes(ctx context.Context, balde, prefixo, delim, deChave, deVid string, f func(pasta string, m *Meta, atual bool) bool) error {
	// Objetos de antes do versionamento só existem na listagem comum.
	comuns := &fluxo{c: c, ctx: ctx, b: balde, prefixo: prefixo}
	vers := &fluxo{c: c, ctx: ctx, b: bVersoes, prefixo: balde + "\x00" + prefixo}
	pularChaves := func(ate string) { comuns.pular(ate); vers.pular(balde + "\x00" + ate) }
	pastaDe := func(k string) string {
		if delim != "" && strings.HasPrefix(k, prefixo) {
			if i := strings.Index(k[len(prefixo):], delim); i >= 0 {
				return k[:len(prefixo)+i+len(delim)]
			}
		}
		return ""
	}
	retoma, vigente := false, ""
	if p := pastaDe(deChave); p != "" {
		pularChaves(depoisDoPrefixo(p))
	} else if deVid != "" {
		pularChaves(deChave)
		seq := int64(0)
		if deVid != vidNulo {
			retoma = true
			vers.pular(chaveVersao(balde, deChave, deVid) + "\x00")
		} else if n, err := c.lerVersao(ctx, balde, deChave, vidNulo); err == nil {
			retoma, seq = true, n.seq()
			vers.pular(chaveVersao(balde, deChave, inicioVid(seq)))
		} else if !errors.Is(err, errNaoExiste) {
			return err
		} // a "null" foi apagada entre as páginas: melhor repetir a chave do que omitir versões
		if retoma {
			vig, err := c.registro(ctx, balde, deChave)
			if err != nil {
				return err
			}
			if vig.vivo() {
				vigente = vig.versaoS3()
			}
		}
	} else if deChave != "" {
		pularChaves(deChave + "\x01") // o "\x00" só aparece separando a versão
	}
	for {
		mc, err := comuns.ver()
		if err != nil {
			return err
		}
		mv, err := vers.ver()
		if err != nil {
			return err
		}
		if mc == nil && mv == nil {
			return nil
		}
		k := ""
		if mv != nil {
			_, k = origem(mv.B, mv.K)
		}
		if mc != nil && (mv == nil || mc.K < k) {
			k = mc.K
		}
		if p := pastaDe(k); p != "" {
			if f(p, nil, false) {
				return nil
			}
			pularChaves(depoisDoPrefixo(p))
			continue
		}
		grupo := chaveVersao(balde, k, "")
		var nula *Meta
		if mc != nil && mc.K == k && mc.Vid == "" {
			nula = mc
		} else if nula, err = vers.nulaDe(grupo); err != nil {
			return err
		} else if nula == nil && !c.unico() && !c.distribuido.Load() {
			if nula, err = c.nula(ctx, balde, k); err != nil {
				return err
			}
			if !nula.vivo() {
				nula = nil
			}
		}
		meio := retoma && k == deChave
		if meio && nula != nil && (deVid == vidNulo || nula.seq() >= seqDoVid(deVid)) {
			nula = nil // já saiu na página anterior
		}
		for primeira := true; ; {
			if mv, err = vers.ver(); err != nil {
				return err
			}
			if mv != nil && mv.K == grupo+vidNulo {
				vers.pular(mv.K + "\x00")
				continue
			}
			if mv != nil && !strings.HasPrefix(mv.K, grupo) {
				mv = nil
			}
			m := mv
			if nula != nil && (mv == nil || nula.seq() > mv.seq()) {
				m, nula = nula, nil
			} else if mv == nil {
				break
			} else {
				vers.pular(mv.K + "\x00")
			}
			atual := primeira
			primeira = false
			if meio {
				atual = m.versaoS3() == vigente
			}
			if f("", m.comoObjeto(), atual) {
				return nil
			}
		}
		comuns.pular(k + "\x00")
	}
}

// nulaDe acha a versão "null" do grupo que está no começo do fluxo. Ela vem
// por último no índice, mas pode ser a mais nova.
func (f *fluxo) nulaDe(grupo string) (*Meta, error) {
	for _, m := range f.buf {
		if !strings.HasPrefix(m.K, grupo) {
			return nil, nil
		}
		if m.Vid == vidNulo {
			return m, nil
		}
	}
	if f.fim {
		return nil, nil
	}
	m, err := f.c.ler(f.ctx, f.b, grupo+vidNulo)
	if errors.Is(err, errNaoExiste) {
		return nil, nil
	}
	return m, err
}

// ---------- API ----------

func porVersao(w http.ResponseWriter, m *Meta) {
	if m.Vid != "" {
		w.Header().Set("X-Amz-Version-Id", m.Vid)
	}
	if m.Marca {
		w.Header().Set("X-Amz-Delete-Marker", "true")
	}
}

// versaoPedida lê o versionId de uma consulta; "" é a vigente.
func versaoPedida(q url.Values) (string, error) {
	v := q.Get("versionId")
	if q.Has("versionId") && !reVid.MatchString(v) {
		return "", &Erro{"InvalidArgument", "versionId inválido.", 400}
	}
	return v, nil
}

// lerObjeto devolve o objeto vigente ou a versão pedida. Se for um marcador,
// devolve o marcador junto com o erro.
func (s *Servidor) lerObjeto(ctx context.Context, b, k, vid string) (*Meta, error) {
	if vid != "" {
		m, err := s.c.lerVersao(ctx, b, k, vid)
		if errors.Is(err, errNaoExiste) {
			return nil, eSemVersao
		} else if err == nil && m.Marca {
			return m, eMarcador
		}
		return m, err
	}
	m, err := s.c.registro(ctx, b, k)
	if err != nil {
		return nil, err
	}
	if !m.vivo() {
		return nil, eSemObjeto
	}
	if m.Marca {
		return m, eSemObjeto
	}
	return m, nil
}

// apagarObjeto atende uma exclusão da API: sem vid, a exclusão comum; com vid,
// a definitiva, com fura como em excluirVersaoFurando. Devolve o marcador
// criado ou a versão apagada, se houver.
func (s *Servidor) apagarObjeto(ctx context.Context, balde, chave, vid string, fura bool) (*Meta, error) {
	if vid != "" {
		return s.c.excluirVersaoFurando(ctx, balde, chave, vid, fura, nil)
	}
	est, err := s.c.estadoVersoes(ctx, balde)
	if err != nil {
		return nil, err
	}
	if est == "" {
		return nil, s.c.apagar(ctx, balde, chave)
	}
	m := &Meta{B: balde, K: chave, Del: true, Mod: time.Now().UnixMilli()}
	if err := s.c.publicar(ctx, m, s.c.donos(balde, chave), nil); err != nil {
		return nil, err
	}
	return m, nil
}

func (s *Servidor) apagarUm(w http.ResponseWriter, r *http.Request, balde, chave string, quem *Quem) error {
	vid, err := versaoPedida(r.URL.Query())
	if err != nil {
		return err
	}
	m, err := s.apagarObjeto(r.Context(), balde, chave, vid, furaGovernanca(r, quem))
	if err != nil {
		return err
	}
	if m != nil {
		porVersao(w, m)
	}
	if vid != "" {
		w.Header().Set("X-Amz-Version-Id", vid)
	}
	w.WriteHeader(204)
	return nil
}

type xmlVersionamento struct {
	XMLName   xml.Name `xml:"VersioningConfiguration"`
	X         string   `xml:"xmlns,attr,omitempty"`
	Status    string   `xml:",omitempty"`
	MfaDelete string   `xml:",omitempty"`
}

func (s *Servidor) gravarVersionamento(w http.ResponseWriter, r *http.Request, nome string, as *ctxAssin) error {
	corpo, err := lerPequeno(r, as, 64<<10)
	if err != nil {
		return err
	}
	var x xmlVersionamento
	if xml.Unmarshal(corpo, &x) != nil || x.MfaDelete != "" && x.MfaDelete != "Enabled" && x.MfaDelete != "Disabled" {
		return eXML
	}
	if x.MfaDelete == "Enabled" || r.Header.Get("X-Amz-Mfa") != "" {
		return &Erro{"NotImplemented", "O Paiol não oferece MfaDelete (exclusão com segundo fator). Envie só o Status.", 501}
	}
	if x.Status == "" {
		return &Erro{"IllegalVersioningConfigurationException", "Informe o Status: Enabled ou Suspended.", 400}
	}
	if x.Status != versAtivo && x.Status != versSuspenso {
		return eXML
	}
	ctx := context.WithoutCancel(r.Context())
	bd, err := s.lerBalde(ctx, nome)
	if err != nil {
		return err
	}
	if bd.Versoes == "" && !s.c.unico() {
		// Um servidor desatualizado apagaria versões sem saber que elas existem.
		for _, e := range s.c.estados(ctx) {
			if !e.NoAr || !e.Versiona {
				return &Erro{"ServiceUnavailable", "Para ligar o versionamento, todos os servidores precisam estar no ar e na mesma versão do Paiol.", 503}
			}
		}
	}
	err = s.mudarBaldeSe(ctx, nome, func(b *Balde) error {
		if b.Trava != nil && x.Status != versAtivo {
			return eTravaVersoes
		}
		b.Versoes = x.Status
		return nil
	})
	if err != nil {
		return err
	}
	if !s.c.unico() {
		// Os outros servidores lembram a configuração por alguns segundos. Só
		// responde quando já vale em todos: quem recebeu o OK pode sobrescrever.
		time.Sleep(s.baldes.ttl + time.Second)
		if bd, err = s.lerBalde(ctx, nome); err != nil {
			return err
		}
		if bd.Versoes != x.Status {
			return &Erro{"OperationAborted", "Outra pessoa mudou o versionamento deste balde ao mesmo tempo. Confira e tente de novo.", 409}
		}
	}
	w.WriteHeader(200)
	return nil
}

func (s *Servidor) listarVersoes(w http.ResponseWriter, r *http.Request, nome string) error {
	q := r.URL.Query()
	lim, cod, err := opcoesLista(q)
	if err != nil {
		return err
	}
	deChave, deVid := q.Get("key-marker"), q.Get("version-id-marker")
	if deVid != "" && (deChave == "" || !reVid.MatchString(deVid)) {
		return &Erro{"InvalidArgument", "version-id-marker inválido ou sem key-marker.", 400}
	}
	type xv struct {
		XMLName      xml.Name
		ETag         string `xml:",omitempty"`
		Size         *int64 `xml:",omitempty"`
		StorageClass string `xml:",omitempty"`
		Key          string
		VersionId    string
		IsLatest     bool
		LastModified string
		Owner        xmlDono
	}
	type xp struct{ Prefix string }
	var res struct {
		XMLName             xml.Name `xml:"ListVersionsResult"`
		X                   string   `xml:"xmlns,attr"`
		Name, Prefix        string
		KeyMarker           string
		VersionIdMarker     string
		NextKeyMarker       string `xml:",omitempty"`
		NextVersionIdMarker string `xml:",omitempty"`
		MaxKeys             int
		Delimiter           string `xml:",omitempty"`
		EncodingType        string `xml:",omitempty"`
		IsTruncated         bool
		Itens               []xv
		CommonPrefixes      []xp
	}
	prefixo, delim := q.Get("prefix"), q.Get("delimiter")
	res.X, res.Name, res.Prefix, res.Delimiter, res.MaxKeys, res.EncodingType = xmlnsS3, nome, cod(prefixo), cod(delim), lim, q.Get("encoding-type")
	res.KeyMarker, res.VersionIdMarker = cod(deChave), deVid
	if lim > 0 {
		n, ultChave, ultVid := 0, "", ""
		err := s.c.listarVersoes(r.Context(), nome, prefixo, delim, deChave, deVid, func(pasta string, m *Meta, atual bool) bool {
			if n == lim {
				res.IsTruncated, res.NextKeyMarker, res.NextVersionIdMarker = true, cod(ultChave), ultVid
				return true
			}
			n++
			if m == nil {
				res.CommonPrefixes = append(res.CommonPrefixes, xp{cod(pasta)})
				ultChave, ultVid = pasta, ""
				return false
			}
			x := xv{XMLName: xml.Name{Local: "DeleteMarker"}, Key: cod(m.K), VersionId: m.versaoS3(), IsLatest: atual, LastModified: m.hora().Format(dataISO), Owner: donoPadrao}
			if !m.Marca {
				x.XMLName.Local, x.ETag, x.Size, x.StorageClass = "Version", `"`+m.ETag+`"`, &m.Tam, "STANDARD"
			}
			res.Itens = append(res.Itens, x)
			ultChave, ultVid = m.K, m.versaoS3()
			return false
		})
		if err != nil {
			return err
		}
	}
	return escreverXML(w, 200, res)
}
