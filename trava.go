package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Trava de objetos (Object Lock): uma versão travada não pode ser apagada.
//
// A trava pedida no envio, ou a padrão do balde, nasce em Meta.Dados e não muda
// mais. Qualquer mudança depois disso vai para o registro da versão no balde
// interno _travas, que então vale no lugar dela. Ele só muda por mudarRegistro,
// que não perde mudanças simultâneas, e fica fora do registro do objeto: mexer
// em etiquetas ao mesmo tempo não alcança a trava.
//
// Quem apaga uma versão passa antes pelo mesmo registro e a marca como Apagada.
// Travar e apagar disputam ali: só um dos dois é confirmado.
//
// A versão "null" é a única que pode ter conteúdos diferentes em cada servidor:
// uma gravação que falhou, ou o disco antigo de quem volta para a lista. Quando a
// trava protege um deles:
//   - ele chega a todos os donos, e uma mudança de servidores só termina com ele lá;
//   - outro mais velho já foi trocado por ele, e pode sair;
//   - outro mais novo pode ter sido confirmado a alguém: nunca se perde. Vira uma
//     versão própria (veja propria), com o mesmo id em todos os servidores.

const (
	bTravas = "_travas" // mesma chave de _versoes

	modoGov  = "GOVERNANCE"
	modoConf = "COMPLIANCE"
)

type Trava struct {
	Modo   string `json:"modo,omitempty"`
	Ate    int64  `json:"ate,omitempty"`    // ms
	Guarda string `json:"guarda,omitempty"` // ON, OFF ou vazio (nunca pedida)
	// Só no registro de _travas.
	Seq     int64  `json:"seq,omitempty"`     // de qual conteúdo é a trava: a versão "null" pode ter tido outros
	Apagada bool   `json:"apagada,omitempty"` // exclusão autorizada; não aceita mais trava
	Op      string `json:"op,omitempty"`      // quem gravou, para só desfazer o que é seu
}

// RegraTrava é a configuração do balde. Existir já quer dizer trava ligada; o
// resto é o padrão das gravações novas.
type RegraTrava struct {
	Modo string `json:"modo,omitempty"`
	Dias int    `json:"dias,omitempty"`
	Anos int    `json:"anos,omitempty"`
}

var (
	errTravada = errors.New("versão travada")

	eTravado      = &Erro{"AccessDenied", "Esta versão está travada: não pode ser apagada, nem ter a retenção encurtada, até o prazo vencer ou a guarda legal ser tirada.", 403}
	eSendoApagada = &Erro{"OperationAborted", "Esta versão está sendo apagada e não pode mais ser travada.", 409}
	eBaldeSemTrav = &Erro{"InvalidRequest", "Este balde não tem a trava de objetos ligada.", 400}
	eSemTrava     = &Erro{"NoSuchObjectLockConfiguration", "Esta versão não tem essa trava.", 404}
	eTravaVersoes = &Erro{"InvalidBucketState", "A trava de objetos exige o versionamento ligado, e ele não pode ser suspenso depois.", 409}
	eDataPassada  = &Erro{"InvalidArgument", "A data da retenção precisa estar no futuro.", 400}
	eServVelho    = &Erro{"ServiceUnavailable", "Para ligar a trava de objetos, todos os servidores precisam estar no ar e na mesma versão do Paiol.", 503}
	eNullOcupada  = &Erro{"ServiceUnavailable", "Para travar um arquivo de antes do versionamento, todos os servidores que o guardam precisam estar no ar e com a mesma cópia. Tente de novo em instantes.", 503}
)

// lerTrava lê a trava guardada em um registro; nil se não houver. Campo
// desconhecido é erro: quem não entende a trava inteira não pode apagar.
func (m *Meta) lerTrava() (*Trava, error) {
	if len(m.Dados) == 0 {
		return nil, nil
	}
	d := json.NewDecoder(bytes.NewReader(m.Dados))
	d.DisallowUnknownFields()
	t := &Trava{}
	return t, d.Decode(t)
}

func (m *Meta) porTrava(t Trava) (err error) {
	m.Dados, err = json.Marshal(t)
	return
}

// travaDaVersao devolve o que vale para a versão m, dado o registro de _travas.
func travaDaVersao(reg, m *Meta) (Trava, error) {
	if reg.vivo() {
		t, err := reg.lerTrava()
		if err != nil {
			return Trava{}, err
		}
		if t != nil && t.Seq == m.seq() {
			return *t, nil
		}
	}
	t, err := m.lerTrava()
	if t == nil || err != nil {
		return Trava{}, err
	}
	return *t, nil
}

// outraTravada devolve erro se o registro protege outro conteúdo da "null", e não
// m. A "null" lida pode ser a sobra de um servidor que voltou para a lista, e a
// travada ser a que os outros guardam: mexer no registro por uma solta a outra.
func outraTravada(reg, m *Meta, hora time.Time, fura bool) error {
	if !reg.vivo() {
		return nil
	}
	t, err := reg.lerTrava()
	if err != nil || t == nil || t.Apagada || t.Seq == m.seq() {
		return err
	}
	return t.impede(hora, fura)
}

func (t *Trava) retida(hora time.Time) bool { return t.Modo != "" && t.Ate > hora.UnixMilli() }

// impede devolve erro se a versão não puder ser apagada. fura é o administrador
// pedindo para passar por cima de GOVERNANCE.
func (t *Trava) impede(hora time.Time, fura bool) error {
	if t.Guarda == "ON" || t.retida(hora) && (t.Modo != modoGov || !fura) {
		return eTravado
	}
	return nil
}

// reter troca a retenção. Modo vazio a tira.
func (t *Trava) reter(modo string, ate int64, hora time.Time, fura bool) error {
	menor := modo != t.Modo || ate < t.Ate
	if t.retida(hora) && menor && (t.Modo != modoGov || !fura) {
		return eTravado
	}
	t.Modo, t.Ate = modo, ate
	return nil
}

func (r *RegraTrava) ate(desde time.Time) int64 {
	return desde.AddDate(r.Anos, 0, r.Dias).UnixMilli()
}

// ---------- cluster ----------

// horaSegura é a hora do relógio mais atrasado entre os servidores no ar: um
// relógio adiantado não pode vencer uma retenção antes do tempo.
func (c *Cluster) horaSegura(ctx context.Context) (time.Time, error) {
	if c.unico() {
		return time.Now(), nil
	}
	// Entre uma consulta e outra, conta pelo tempo corrido, que não muda se
	// alguém acertar o relógio deste servidor.
	if x, ok := c.relogio.pegar(""); ok {
		return x[0].Add(time.Since(x[1])), nil
	}
	fora, ini := 0, time.Now()
	hora := ini
	for _, e := range c.estados(ctx) {
		if !e.NoAr {
			fora++
			continue
		}
		if h := time.UnixMilli(e.Hora); h.Before(hora) {
			hora = h
		}
	}
	if fora >= c.escrita() {
		return time.Time{}, errQuorum
	}
	c.relogio.por("", [2]time.Time{hora, ini})
	return hora.Add(time.Since(ini)), nil
}

// regraDe diz a configuração de trava do balde; nil é trava desligada.
func (c *Cluster) regraDe(ctx context.Context, balde string) (*RegraTrava, error) {
	if c.regraTrava == nil || interno(balde) {
		return nil, nil
	}
	return c.regraTrava(ctx, balde)
}

// travarNovo confere a trava pedida em uma gravação e aplica a padrão do balde.
func (r *RegraTrava) travarNovo(m *Meta) error {
	t, err := m.lerTrava()
	if err != nil {
		return err
	}
	if r == nil {
		if t != nil {
			return eBaldeSemTrav
		}
		return nil
	}
	if r.Modo == "" || t != nil && t.Modo != "" {
		return nil
	}
	if t == nil {
		t = &Trava{}
	}
	t.Modo, t.Ate = r.Modo, r.ate(m.hora())
	return m.porTrava(*t)
}

// travaDe lê a trava que vale para uma versão.
func (c *Cluster) travaDe(ctx context.Context, m *Meta) (Trava, error) {
	reg, err := c.registro(ctx, bTravas, chaveVersao(m.B, m.K, m.versaoS3()))
	if err != nil {
		return Trava{}, err
	}
	return travaDaVersao(reg, m)
}

// podeApagar diz se uma versão pode ser apagada de vez agora: nil, eTravado ou
// o erro que impediu de saber, que também quer dizer não. É só uma consulta,
// para não tentar à toa: quem garante é excluirVersao.
func (c *Cluster) podeApagar(ctx context.Context, m *Meta) error {
	if m.Marca {
		return nil
	}
	t, err := c.travaDe(ctx, m)
	if err != nil || t.Apagada {
		return err
	}
	hora, err := c.horaSegura(ctx)
	if err != nil {
		return err
	}
	return t.impede(hora, false)
}

// mudarTrava muda a trava de uma versão. vid vazio é a vigente. f recebe a trava
// atual e pode ser chamada mais de uma vez.
func (c *Cluster) mudarTrava(ctx context.Context, b, k, vid string, f func(t *Trava, hora time.Time) error) error {
	ctx = context.WithoutCancel(ctx)
	if c.unico() {
		t := c.trava(b, k)
		t.Lock()
		defer t.Unlock()
	}
	if vid == "" {
		vig, err := c.ler(ctx, b, k)
		if err != nil {
			return err
		}
		vid = vig.versaoS3()
	}
	m, err := c.lerVersao(ctx, b, k, vid)
	if err != nil {
		return err
	}
	if m.Marca {
		return eMarcador
	}
	hora, err := c.horaSegura(ctx)
	if err != nil {
		return err
	}
	chave, op, criou := chaveVersao(b, k, vid), hexAleatorio(8), false
	mudar := func(reg *Meta) (*Meta, error) {
		t, err := travaDaVersao(reg, m)
		if err != nil {
			return nil, err
		}
		if t.Apagada {
			return nil, eSendoApagada
		}
		if outraTravada(reg, m, hora, false) != nil {
			return nil, eNullOcupada
		}
		if err := f(&t, hora); err != nil {
			return nil, err
		}
		criou = reg == nil
		t.Seq, t.Op = m.seq(), op
		n := &Meta{}
		return n, n.porTrava(t)
	}
	if c.unico() {
		return c.mudarTravaLocal(chave, mudar)
	}
	if vid == vidNulo {
		if m.Vid == "" { // vira a versão "null" de verdade
			if _, err := c.ajustar(ctx, b, k, vid, func(*Meta) error { return nil }); err != nil {
				return err
			}
		}
		if err := c.nulaEmTodos(ctx, b, k, m.seq()); err != nil {
			return err
		}
	}
	if err := c.mudarRegistro(ctx, bTravas, chave, mudar); err != nil {
		return err
	}
	// A versão pode ter sido apagada entre a leitura e a trava. Quem apaga
	// depois da trava a encontra.
	if vid == vidNulo {
		err = c.nulaEmTodos(ctx, b, k, m.seq())
	}
	if err == nil {
		var x *Meta
		if x, err = c.lerVersao(ctx, b, k, vid); err == nil && x.seq() != m.seq() {
			err = errNaoExiste
		}
	}
	if err != nil && criou {
		c.esquecerTrava(ctx, chave, func(t *Trava) bool { return t.Op == op })
	}
	return err
}

// mudarTravaLocal é o mudarRegistro de um servidor só, para quem já segura a
// trava do objeto.
func (c *Cluster) mudarTravaLocal(chave string, f func(*Meta) (*Meta, error)) error {
	reg, err := c.arm.meta(bTravas, chave)
	if err != nil {
		return err
	}
	n, err := f(reg)
	if err != nil {
		return err
	}
	n.B, n.K, n.V, n.Mod = bTravas, chave, proximaVersao(reg), time.Now().UnixMilli()
	return c.arm.confirmar(n)
}

// nulaEmTodos confere que todos os donos têm a versão "null" com o mesmo
// conteúdo, e a trava dela, se houver. A "null" é a única versão que pode ser
// trocada por outra: com a trava em todos eles, nenhum aceita a troca, nem de
// um servidor que ainda se lembre do balde sem versionamento (veja conferirTrava).
func (c *Cluster) nulaEmTodos(ctx context.Context, b, k string, seq int64) error {
	chave := chaveVersao(b, k, vidNulo)
	// Antes de levar qualquer coisa: outra mais nova pode ter sido confirmada, e
	// quem a gravou a conhece por "null".
	for _, n := range c.donos(b, k) {
		for _, id := range [][2]string{{bVersoes, chave}, {b, k}} {
			x, err := c.noMeta(ctx, n, id[0], id[1])
			if err != nil {
				return eNullOcupada
			}
			if x.vivo() && x.versaoS3() == vidNulo && x.seq() > seq {
				c.pedirReparo()
				return eNullOcupada
			}
		}
	}
	for _, id := range [][2]string{{bTravas, chave}, {bVersoes, chave}, {b, k}} {
		m, err := c.registro(ctx, id[0], id[1])
		if err != nil {
			return err
		}
		if id[0] == bVersoes && !m.vivo() {
			return errNaoExiste
		}
		if m == nil {
			continue
		}
		for _, n := range c.donos(b, k) {
			if err := c.entregar(ctx, n, m); err != nil && !ehErro(err, errVersaoApagada) {
				return eNullOcupada
			}
			x, err := c.noMeta(ctx, n, id[0], id[1])
			if err != nil || x == nil {
				return eNullOcupada
			}
			if id[0] != bTravas && x.vivo() && x.versaoS3() == vidNulo && x.seq() != seq {
				c.pedirReparo() // uma gravação antiga que só este servidor recebeu
				return eNullOcupada
			}
		}
	}
	return nil
}

// autorizarExclusao marca a versão como Apagada, se a trava deixar. usou diz se
// o balde ou a versão têm trava; sem ela não há o que marcar, nem pedido a mais
// aos outros servidores. Se este ainda não souber que a trava foi ligada, quem
// recusa é conferirTrava.
//
// A marca não se desfaz: depois dela a exclusão pode já estar em algum servidor.
// Se uma queda impedir o resto, a versão continua legível, não aceita trava, e
// sai quando pedirem a exclusão de novo.
func (c *Cluster) autorizarExclusao(ctx context.Context, m *Meta, fura bool) (usou bool, err error) {
	if m.Marca && m.versaoS3() != vidNulo {
		return false, nil // marcador não se trava, mas o "null" pode esconder a "null" travada
	}
	chave := chaveVersao(m.B, m.K, m.versaoS3())
	// Enquanto os registros mudam de dono, nem este servidor nem uma maioria sabe
	// dizer que não há trava: só mudarRegistro, que lê o que todos têm.
	if len(m.Dados) == 0 && (c.unico() || c.distribuido.Load()) {
		if reg, err := c.arm.meta(bTravas, chave); err != nil {
			return false, err
		} else if !reg.vivo() {
			if r, err := c.regraDe(ctx, m.B); err != nil || r == nil {
				return false, err
			}
		}
	}
	hora, err := c.horaSegura(ctx)
	if err != nil {
		return false, err
	}
	marcar := func(reg *Meta) (*Meta, error) {
		t, err := travaDaVersao(reg, m)
		if err != nil {
			return nil, err
		}
		if !t.Apagada {
			if err := outraTravada(reg, m, hora, fura); err != nil {
				return nil, err
			}
		}
		if !t.Apagada {
			if err := t.impede(hora, fura); err != nil {
				return nil, err
			}
		}
		n := &Meta{}
		return n, n.porTrava(Trava{Seq: m.seq(), Apagada: true})
	}
	if c.unico() {
		return true, c.mudarTravaLocal(chave, marcar)
	}
	return true, c.mudarRegistro(ctx, bTravas, chave, marcar)
}

// travadaEscondida procura, em todos os servidores, uma versão travada que morta,
// uma exclusão que falhou, esconde. O reparo ainda vai desfazer essa exclusão.
func (c *Cluster) travadaEscondida(ctx context.Context, morta *Meta, fura bool) error {
	b, _ := origem(morta.B, morta.K)
	if r, err := c.regraDe(ctx, b); err != nil || r == nil {
		return err
	}
	reg := c.emTodos(ctx, bTravas, morta.K)
	for _, n := range c.nos {
		x, err := c.noMeta(ctx, n, bVersoes, morta.K)
		if err != nil || !x.vivo() {
			continue
		}
		if certa, err := morta.exclusaoCerta(x.seq()); err != nil || certa {
			return err
		}
		t, err := travaDaVersao(reg, x)
		if err != nil {
			return err
		}
		if t == (Trava{}) || t.Apagada {
			continue
		}
		hora, err := c.horaSegura(ctx)
		if err != nil {
			return err
		}
		if err := t.impede(hora, fura); err != nil {
			return err
		}
		return errQuorum // pode sair, mas só depois do reparo
	}
	return nil
}

// esquecerTrava tira, em cluster, o registro que não serve mais. Se falhar, só
// sobra ele no índice.
func (c *Cluster) esquecerTrava(ctx context.Context, chave string, se func(*Trava) bool) {
	tirar := func(reg *Meta) (*Meta, error) {
		if !reg.vivo() {
			return nil, errNaoExiste
		}
		if t, err := reg.lerTrava(); err != nil || t == nil || !se(t) {
			return nil, errTravada
		}
		return &Meta{Del: true}, nil
	}
	c.mudarRegistro(ctx, bTravas, chave, tirar)
}

// limparTravas tira os registros de trava de um balde que está saindo. Só saem
// os de versões que já não existem: sobram se algo caiu no meio de uma mudança,
// e o da "null" impediria gravar a mesma chave em um balde recriado sem
// versionamento. Na dúvida, o registro fica.
func (c *Cluster) limparTravas(ctx context.Context, balde string) {
	var regs []*Meta
	c.listar(ctx, bTravas, balde+"\x00", "", func(m *Meta) (string, bool) { regs = append(regs, m); return "", false })
	for _, r := range regs {
		if t, err := r.lerTrava(); err == nil && t != nil && c.sumiuDeTodos(ctx, r.K) {
			c.esquecerTrava(ctx, r.K, func(x *Trava) bool { return *x == *t })
		}
	}
}

// sumiuDeTodos diz se todos os servidores responderam que não têm a versão.
func (c *Cluster) sumiuDeTodos(ctx context.Context, chave string) bool {
	b, k := origem(bVersoes, chave)
	for _, n := range c.nos {
		v, err := c.noMeta(ctx, n, bVersoes, chave)
		if err != nil || v.vivo() {
			return false
		}
		o, err := c.noMeta(ctx, n, b, k)
		if err != nil || o.vivo() && chaveVersao(b, k, o.versaoS3()) == chave {
			return false
		}
	}
	return true
}

// ---------- disco ----------

// travaViva lê a trava guardada aqui para uma versão; nil se não houver ou se a
// exclusão dela já foi autorizada.
func travaViva(tx *bolt.Tx, b, k, vid string) (*Trava, error) {
	reg, err := lerIdx(tx, chaveIdx(bTravas, chaveVersao(b, k, vid)))
	if err != nil || !reg.vivo() {
		return nil, err
	}
	t, err := reg.lerTrava()
	if err != nil || t == nil || t.Apagada {
		return nil, err
	}
	return t, nil
}

// protegida diz se a trava é deste conteúdo, tenha ela nascido com ele ou não.
// Não olha o prazo: em balde com trava, exclusão certa vem sempre marcada.
func protegida(tx *bolt.Tx, m *Meta) (bool, error) {
	if !m.vivo() {
		return false, nil
	}
	b, k := origem(m.B, m.K)
	if interno(b) {
		return false, nil
	}
	reg, err := lerIdx(tx, chaveIdx(bTravas, chaveVersao(b, k, m.versaoS3())))
	if err != nil {
		return false, err
	}
	if reg.vivo() {
		t, err := reg.lerTrava()
		return t != nil && !t.Apagada && t.Seq == m.seq(), err
	}
	return len(m.Dados) > 0, nil
}

// exclusaoCerta diz se m é a exclusão, já autorizada, da versão de ordem seq.
func (m *Meta) exclusaoCerta(seq int64) (bool, error) {
	if m == nil || !m.Del || m.B != bVersoes || m.Seq != seq {
		return false, nil
	}
	t, err := m.lerTrava()
	return t != nil && t.Apagada, err
}

// conferirTrava é a última barreira, em cada servidor, para o que não passou
// por autorizarExclusao: um servidor desatualizado, um que leu o balde antes de a
// trava ser ligada e só agora terminou, ou a sobra de uma exclusão que falhou. O
// que se apaga pode ser outro conteúdo da "null"; o que conta é o que está aqui.
func (a *Armazem) conferirTrava(tx *bolt.Tx, m *Meta) error {
	b, k := origem(m.B, m.K)
	if interno(b) {
		return nil
	}
	copia, err := lerIdx(tx, chaveIdx(bVersoes, chaveVersao(b, k, m.versaoS3())))
	if err != nil {
		return err
	}
	vig, err := lerIdx(tx, chaveIdx(b, k))
	if err != nil {
		return err
	}
	copiaProt, err := protegida(tx, copia)
	if err != nil {
		return err
	}
	switch {
	case m.B == bVersoes && m.Del:
		t, err := travaViva(tx, b, k, m.Vid)
		if err != nil {
			return err
		}
		vigProt := false // o vigente pode ser a única cópia dela
		if vig.vivo() && vig.versaoS3() == m.Vid {
			if vigProt, err = protegida(tx, vig); err != nil {
				return err
			}
		}
		certa, err := m.exclusaoCerta(m.Seq)
		if err != nil {
			return err
		}
		if certa && (!copiaProt || copia.seq() == m.Seq) && (!vigProt || vig.seq() == m.Seq) {
			return nil
		}
		// A que nasceu travada só sai com a marca, mesmo já tendo a exclusão no registro.
		nasceu := copia.vivo() && copia.seq() == m.Seq && len(copia.Dados) > 0
		if !copiaProt && !vigProt && !nasceu && (t == nil || t.Seq != m.Seq) {
			return nil
		}
		if copiaProt || nasceu {
			// Passa à frente da exclusão recusada, para o reparo desfazê-la em
			// quem a aceitou.
			y := *copia
			y.V = max(copia.V, versaoTroca(m.V))
			if _, _, err := a.trocarRegistro(tx, &y); err != nil {
				return err
			}
		}
		return errTravada
	case m.B != bVersoes && vig.viraNula(m): // o que houver aqui de antes do versionamento vira a "null"
		return conferirNula(tx, b, k, vig)
	case m.deTroca():
		return nil
	case m.Del: // o objeto de antes do versionamento pode não ter outra cópia
		if !vig.vivo() || vig.Vid != "" {
			return nil
		}
		if p, err := protegida(tx, vig); err != nil || !p {
			return err
		}
		return errTravada
	case m.versaoS3() == vidNulo:
		t, err := travaViva(tx, b, k, vidNulo)
		if err != nil {
			return err
		}
		if t != nil && m.seq() < t.Seq {
			return errVersaoApagada // a travada já a trocou
		} else if t != nil && t.Seq != m.seq() {
			return errTravada
		}
		return conferirNula(tx, b, k, m)
	}
	return nil
}

// conferirNula recusa que m tome o lugar de outra "null" guardada aqui, se ela
// estiver protegida.
func conferirNula(tx *bolt.Tx, b, k string, m *Meta) error {
	x, err := lerIdx(tx, chaveIdx(bVersoes, chaveVersao(b, k, vidNulo)))
	if err != nil || !x.vivo() || x.seq() == m.seq() {
		return err
	}
	if t, err := travaViva(tx, b, k, vidNulo); err != nil || t != nil && t.Seq == x.seq() && m.seq() < t.Seq {
		return err // m é mais velha: a travada, que está aqui, já a trocou
	}
	if p, err := protegida(tx, x); err != nil || !p {
		return err
	}
	return errTravada
}

// propria devolve m, uma "null", como versão com id próprio. O id sai do conteúdo:
// todos os servidores chegam ao mesmo, sem combinar.
func (m *Meta) propria() *Meta {
	r := m.comoVersao()
	b, k := origem(r.B, r.K)
	r.Vid = fmt.Sprintf("%s%.16s", inicioVid(r.Seq), r.Blob+strings.Repeat("0", 16)) // marcador não tem conteúdo
	r.K = chaveVersao(b, k, r.Vid)
	return r
}

// separarNula libera o lugar da "null" para a travada: outra mais nova, guardada
// aqui, passa a ser uma versão própria.
func (a *Armazem) separarNula(tx *bolt.Tx, b, k string) (mexidos []*Meta, err error) {
	t, err := travaViva(tx, b, k, vidNulo)
	if err != nil || t == nil {
		return nil, err
	}
	for _, id := range [][2]string{{bVersoes, chaveVersao(b, k, vidNulo)}, {b, k}} {
		x, err := lerIdx(tx, chaveIdx(id[0], id[1]))
		if err != nil {
			return nil, err
		}
		if !x.vivo() || x.versaoS3() != vidNulo || x.seq() <= t.Seq {
			continue
		}
		p := x.propria()
		if _, _, err := a.trocarRegistro(tx, p); err != nil {
			return nil, err
		}
		mexidos = append(mexidos, p)
		if p, err = lerIdx(tx, chaveIdx(p.B, p.K)); err != nil {
			return nil, err
		}
		if id[0] == b && p.vivo() {
			_, _, err = a.trocarRegistro(tx, novoVigente(b, k, p, versaoTroca(x.V)))
		} else { // se já a apagaram, acertarVigente traz o certo
			err = tx.Bucket(bktMeta).Delete(chaveIdx(id[0], id[1]))
		}
		if err != nil {
			return nil, err
		}
	}
	return mexidos, nil
}

// porVersao põe uma versão em _versoes. A protegida passa à frente de uma
// exclusão sem autorização que tenha chegado antes dela.
func (a *Armazem) porVersao(tx *bolt.Tx, m *Meta) (*Meta, bool, error) {
	x, err := lerIdx(tx, chaveIdx(m.B, m.K))
	if err != nil {
		return nil, false, err
	}
	if x != nil && x.Del && x.V >= m.V {
		p, err := protegida(tx, m)
		if err != nil {
			return nil, false, err
		}
		certa, err := x.exclusaoCerta(m.seq())
		if err != nil {
			return nil, false, err
		}
		if p && !certa {
			y := *m
			y.V = versaoTroca(x.V)
			m = &y
		}
	}
	return a.trocarRegistro(tx, m)
}

func (a *Armazem) temProtegida(m *Meta) (p bool, err error) {
	err = a.db.View(func(tx *bolt.Tx) (err error) { p, err = protegida(tx, m); return })
	return
}

// seguraTrava diz se o registro de trava ainda protege algo guardado aqui: ele só
// sai deste servidor depois da versão.
func seguraTrava(tx *bolt.Tx, reg *Meta) (bool, error) {
	if reg.B != bTravas || !reg.vivo() {
		return false, nil
	}
	b, k := origem(reg.B, reg.K)
	for _, id := range [][]byte{chaveIdx(bVersoes, reg.K), chaveIdx(b, k)} {
		m, err := lerIdx(tx, id)
		if err != nil {
			return true, err
		}
		if m.vivo() && chaveVersao(b, k, m.versaoS3()) == reg.K {
			if p, err := protegida(tx, m); err != nil || p {
				return true, err
			}
		}
	}
	return false, nil
}

// temTravada diz se n já tem a versão protegida m, ou sabe que ela foi apagada com
// autorização. Uma V mais nova lá não basta: pode ser a de uma sobra.
func (c *Cluster) temTravada(ctx context.Context, n *No, m *Meta) (bool, error) {
	b, k := origem(m.B, m.K)
	for _, id := range [][2]string{{bVersoes, chaveVersao(b, k, m.versaoS3())}, {b, k}} {
		x, err := c.noMeta(ctx, n, id[0], id[1])
		if err != nil {
			return false, err
		}
		if x.vivo() && x.versaoS3() == m.versaoS3() && x.seq() == m.seq() {
			return true, nil
		}
		if certa, err := x.exclusaoCerta(m.seq()); err != nil || certa {
			return certa, err
		}
	}
	return false, nil
}

// ---------- API ----------

func modoOK(m string) bool { return m == modoGov || m == modoConf }

// lerRetencao confere a data de uma retenção nova.
func lerRetencao(data string) (int64, error) {
	t, err := time.Parse(time.RFC3339, data)
	if err != nil {
		return 0, &Erro{"InvalidArgument", "Data de retenção inválida. Use o formato 2030-12-31T00:00:00Z.", 400}
	}
	if !t.After(time.Now()) {
		return 0, eDataPassada
	}
	if t.After(time.Now().AddDate(100, 0, 0)) { // e do ano 9999 em diante, alguns clientes nem leem a data
		return 0, &Erro{"InvalidArgument", "A retenção pode ir até 100 anos à frente.", 400}
	}
	return t.UnixMilli(), nil
}

var cabecalhosTrava = []string{"X-Amz-Object-Lock-Mode", "X-Amz-Object-Lock-Retain-Until-Date", "X-Amz-Object-Lock-Legal-Hold"}

// travaDoPedido lê a trava que vem junto de uma gravação; nil se não houver.
func travaDoPedido(r *http.Request) (*Trava, error) {
	// Um engano no nome ou no valor não pode virar um arquivo sem trava.
	for _, c := range []map[string][]string{r.Header, r.URL.Query()} {
		for k, vs := range c {
			if !strings.HasPrefix(strings.ToLower(k), "x-amz-object-lock") {
				continue
			}
			if !slices.ContainsFunc(cabecalhosTrava, func(x string) bool { return strings.EqualFold(x, k) }) {
				return nil, eNaoImplementado
			}
			if slices.Contains(vs, "") {
				return nil, &Erro{"InvalidArgument", "O valor de " + strings.ToLower(k) + " está vazio.", 400}
			}
		}
	}
	var v [3]string
	for i, k := range cabecalhosTrava {
		var err error
		if v[i], err = valorUnico(r, k); err != nil {
			return nil, err
		}
	}
	modo, data, guarda := v[0], v[1], v[2]
	if modo == "" && data == "" && guarda == "" {
		return nil, nil
	}
	t := &Trava{Modo: modo, Guarda: guarda}
	if (modo == "") != (data == "") {
		return nil, &Erro{"InvalidArgument", "x-amz-object-lock-mode e x-amz-object-lock-retain-until-date precisam vir juntos.", 400}
	}
	if guarda != "" && guarda != "ON" && guarda != "OFF" {
		return nil, &Erro{"InvalidArgument", "x-amz-object-lock-legal-hold deve ser ON ou OFF.", 400}
	}
	if modo != "" {
		if !modoOK(modo) {
			return nil, &Erro{"InvalidArgument", "x-amz-object-lock-mode deve ser GOVERNANCE ou COMPLIANCE.", 400}
		}
		var err error
		if t.Ate, err = lerRetencao(data); err != nil {
			return nil, err
		}
	}
	return t, nil
}

// travaNoRegistro põe em m a trava pedida junto da gravação, se houver.
func travaNoRegistro(r *http.Request, m *Meta) error {
	t, err := travaDoPedido(r)
	if err != nil || t == nil {
		return err
	}
	return m.porTrava(*t)
}

// conferirTravaPedida recusa já no começo do envio o que publicar recusaria no fim.
func (s *Servidor) conferirTravaPedida(ctx context.Context, m *Meta) error {
	if len(m.Dados) == 0 {
		return nil
	}
	bd, err := s.balde(ctx, m.B)
	if err == nil && bd.Trava == nil {
		err = eBaldeSemTrav
	}
	return err
}

// exigirSoma pede, como o S3, um Content-MD5 ou checksum. O valor, se vier no
// cabeçalho, é conferido por novoCorpo.
func exigirSoma(r *http.Request) error {
	sha := r.Header.Get("X-Amz-Content-Sha256")
	noFim := strings.HasPrefix(sha, "STREAMING-") && strings.HasSuffix(sha, "-TRAILER")
	tem := r.Header.Get("Content-Md5") != ""
	for a := range somas {
		tem = tem || r.Header.Get("X-Amz-Checksum-"+a) != "" || noFim && strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Amz-Trailer")), "x-amz-checksum-"+a)
	}
	if !tem {
		return &Erro{"InvalidRequest", "Pedidos com trava de objetos exigem o cabeçalho Content-MD5 ou x-amz-checksum-*.", 400}
	}
	return nil
}

// furaGovernanca diz se o pedido pode passar por cima de uma retenção GOVERNANCE.
func furaGovernanca(r *http.Request, quem *Quem) bool {
	v, err := valorUnico(r, "X-Amz-Bypass-Governance-Retention")
	return err == nil && strings.EqualFold(v, "true") && quem.Admin
}

func porCabecalhosTrava(w http.ResponseWriter, t Trava) {
	if t.Modo != "" {
		w.Header().Set(cabecalhosTrava[0], t.Modo)
		w.Header().Set(cabecalhosTrava[1], time.UnixMilli(t.Ate).UTC().Format(dataISO))
	}
	if t.Guarda != "" {
		w.Header().Set(cabecalhosTrava[2], t.Guarda)
	}
}

type restoXML []struct{ XMLName xml.Name }

// lerXMLExato recusa o que o xml.Unmarshal aceita calado: elemento repetido (o
// último venceria) ou de outro namespace, texto misturado com elementos e
// qualquer coisa fora da raiz.
func lerXMLExato(corpo []byte, x any) error {
	type no struct {
		filhos map[string]bool
		texto  bool
	}
	pilha := []*no{{filhos: map[string]bool{}}} // a primeira posição é o documento
	d := xml.NewDecoder(bytes.NewReader(corpo))
	for {
		tk, err := d.Token()
		if err == io.EOF {
			break
		} else if err != nil {
			return eXML
		}
		n := pilha[len(pilha)-1]
		switch tk := tk.(type) {
		case xml.StartElement:
			outro := tk.Name.Space != "" && tk.Name.Space != xmlnsS3
			if outro || n.filhos[tk.Name.Local] || len(pilha) == 1 && len(n.filhos) > 0 {
				return eXML
			}
			n.filhos[tk.Name.Local] = true
			pilha = append(pilha, &no{filhos: map[string]bool{}})
		case xml.EndElement:
			pilha = pilha[:len(pilha)-1]
		case xml.CharData:
			n.texto = n.texto || len(bytes.TrimSpace(tk)) > 0
		}
		if n.texto && len(n.filhos) > 0 {
			return eXML
		}
	}
	if xml.Unmarshal(corpo, x) != nil {
		return eXML
	}
	return nil
}

type xmlRetencao struct {
	XMLName xml.Name `xml:"Retention"`
	X       string   `xml:"xmlns,attr,omitempty"`
	Mode    string   `xml:",omitempty"`
	Ate     string   `xml:"RetainUntilDate,omitempty"`
	Resto   restoXML `xml:",any"`
}

type xmlGuarda struct {
	XMLName xml.Name `xml:"LegalHold"`
	X       string   `xml:"xmlns,attr,omitempty"`
	Status  string
	Resto   restoXML `xml:",any"`
}

// travaObjeto atende GET e PUT de ?retention e ?legal-hold.
func (s *Servidor) travaObjeto(w http.ResponseWriter, r *http.Request, balde, chave string, bd *Balde, quem *Quem, as *ctxAssin) error {
	ctx := r.Context()
	guarda := r.URL.Query().Has("legal-hold")
	vid, err := versaoPedida(r.URL.Query())
	if err != nil {
		return err
	}
	if bd.Trava == nil {
		return eBaldeSemTrav
	}
	if r.Method == "GET" {
		m, err := s.lerObjeto(ctx, balde, chave, vid)
		if err != nil {
			if m != nil {
				porVersao(w, m)
			}
			return err
		}
		t, err := s.c.travaDe(ctx, m)
		if err != nil {
			return err
		}
		if guarda && t.Guarda != "" {
			return escreverXML(w, 200, xmlGuarda{X: xmlnsS3, Status: t.Guarda})
		}
		if !guarda && t.Modo != "" {
			return escreverXML(w, 200, xmlRetencao{X: xmlnsS3, Mode: t.Modo, Ate: time.UnixMilli(t.Ate).UTC().Format(dataISO)})
		}
		return eSemTrava
	}
	if err := exigirSoma(r); err != nil {
		return err
	}
	corpo, err := lerPequeno(r, as, 64<<10)
	if err != nil {
		return err
	}
	var mudar func(*Trava, time.Time) error
	if guarda {
		var x xmlGuarda
		if lerXMLExato(corpo, &x) != nil || len(x.Resto) > 0 || x.Status != "ON" && x.Status != "OFF" {
			return eXML
		}
		mudar = func(t *Trava, _ time.Time) error { t.Guarda = x.Status; return nil }
	} else {
		var x xmlRetencao
		if lerXMLExato(corpo, &x) != nil || len(x.Resto) > 0 || (x.Mode == "") != (x.Ate == "") || x.Mode != "" && !modoOK(x.Mode) {
			return eXML
		}
		var ate int64
		if x.Mode != "" {
			if ate, err = lerRetencao(x.Ate); err != nil {
				return err
			}
		}
		fura := furaGovernanca(r, quem)
		mudar = func(t *Trava, hora time.Time) error { return t.reter(x.Mode, ate, hora, fura) }
	}
	err = s.c.mudarTrava(ctx, balde, chave, vid, mudar)
	if errors.Is(err, errNaoExiste) && vid != "" {
		return eSemVersao
	} else if err != nil {
		return err
	}
	w.WriteHeader(200)
	return nil
}

type xmlPadrao struct {
	Mode  string
	Days  *int     `xml:",omitempty"`
	Years *int     `xml:",omitempty"`
	Resto restoXML `xml:",any"`
}

type xmlRegraTrava struct {
	DefaultRetention *xmlPadrao
	Resto            restoXML `xml:",any"`
}

type xmlTravaBalde struct {
	XMLName           xml.Name `xml:"ObjectLockConfiguration"`
	X                 string   `xml:"xmlns,attr,omitempty"`
	ObjectLockEnabled string
	Rule              []xmlRegraTrava `xml:",omitempty"`
	Resto             restoXML        `xml:",any"`
}

func lerRegraTrava(corpo []byte) (*RegraTrava, error) {
	var x xmlTravaBalde
	if lerXMLExato(corpo, &x) != nil || x.ObjectLockEnabled != "Enabled" || len(x.Rule) > 1 || len(x.Resto) > 0 {
		return nil, eXML
	}
	g := &RegraTrava{}
	if len(x.Rule) == 0 {
		return g, nil
	}
	p := x.Rule[0].DefaultRetention
	if p == nil || len(x.Rule[0].Resto)+len(p.Resto) > 0 || !modoOK(p.Mode) || (p.Days == nil) == (p.Years == nil) {
		return nil, eXML
	}
	g.Modo = p.Mode
	n, lim := &g.Dias, 36500
	v := p.Days
	if v == nil {
		n, lim, v = &g.Anos, 100, p.Years
	}
	if *v < 1 || *v > lim {
		return nil, &Erro{"InvalidRetentionPeriod", "O prazo padrão deve ficar entre 1 dia e 100 anos.", 400}
	}
	*n = *v
	return g, nil
}

func lerTravaBalde(w http.ResponseWriter, bd *Balde) error {
	g := bd.Trava
	if g == nil {
		return &Erro{"ObjectLockConfigurationNotFoundError", "Não há trava de objetos.", 404}
	}
	x := xmlTravaBalde{X: xmlnsS3, ObjectLockEnabled: "Enabled"}
	if g.Modo != "" {
		p := &xmlPadrao{Mode: g.Modo}
		if g.Dias > 0 {
			p.Days = &g.Dias
		} else {
			p.Years = &g.Anos
		}
		x.Rule = []xmlRegraTrava{{DefaultRetention: p}}
	}
	return escreverXML(w, 200, x)
}

// todosTravam diz se todos os servidores estão no ar e conhecem a trava: um
// desatualizado gravaria sem a retenção padrão e apagaria sem conferir nada.
func (s *Servidor) todosTravam(ctx context.Context) error {
	if s.c.unico() {
		return nil
	}
	for _, e := range s.c.estados(ctx) {
		if !e.NoAr || !e.Trava {
			return eServVelho
		}
	}
	return nil
}

// esperarBalde só volta quando nenhum servidor usa mais a configuração antiga.
func (s *Servidor) esperarBalde() {
	if !s.c.unico() {
		time.Sleep(s.baldes.ttl + time.Second)
	}
}

func (s *Servidor) gravarTravaBalde(w http.ResponseWriter, r *http.Request, nome string, as *ctxAssin) error {
	if err := exigirSoma(r); err != nil {
		return err
	}
	corpo, err := lerPequeno(r, as, 64<<10)
	if err != nil {
		return err
	}
	g, err := lerRegraTrava(corpo)
	if err != nil {
		return err
	}
	ctx := context.WithoutCancel(r.Context())
	if err := s.todosTravam(ctx); err != nil {
		return err
	}
	err = s.mudarBaldeSe(ctx, nome, func(b *Balde) error {
		if b.Versoes != versAtivo {
			return eTravaVersoes
		}
		b.Trava = g
		return nil
	})
	if err != nil {
		return err
	}
	s.esperarBalde()
	w.WriteHeader(200)
	return nil
}
