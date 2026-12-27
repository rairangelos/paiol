package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// Quando a lista de servidores muda, os registros mudam de dono, e o reparo leva
// um tempo para entregá-los. Até lá, uma maioria dos donos novos pode não ter um
// registro que existe, ou ter só um velho: mudarRegistro e registro consultam
// então todos os servidores.
//
// Cada servidor sabe que isso acabou quando todos os outros deram uma volta
// completa de reparo, começada com todos no ar e com a mesma lista: daí em
// diante, tudo o que alguém tinha chegou aos donos. A certeza fica no disco, e
// vale para esta pasta de dados e esta lista de servidores.
//
// Enquanto c.distribuido é falso:
//
//  1. Qualquer servidor, dono ou não, pode ter o único exemplar de um registro,
//     de um conteúdo ou de uma exclusão. Só descarta o seu quem não é dono, com
//     todos no ar e na mesma lista, depois de cada dono ter um igual ou mais novo.
//  2. "Não existe" só é certo se todos responderam, ou se alguém tem a exclusão.
//     Fora disso é errMudanca. Achar basta, se faltarem menos servidores do que
//     uma gravação confirmada alcança. Gravar sem condição não depende disso.
//     Um servidor retirado conta entre os que faltam, e daqui não se sabe dele:
//     retirá-lo com o reparo por fazer, e perder outro, pode mostrar algo velho.
//  3. Pode haver em qualquer um a cópia velha de algo já apagado: nenhuma marca
//     de exclusão é descartada, por mais antiga que seja.
//  4. O objeto de antes do versionamento (sem Vid) pode estar só em quem não foi
//     visto por quem gravou por cima. Um vigente mais novo não quer dizer que
//     ele foi entregue: onde os dois se encontram, ele vira a versão "null"
//     (veja viraNula). Isso vale sempre, para não depender de quem já terminou.
//
// A exceção é o conteúdo sem nenhuma cópia boa: não há o que entregar. O registro
// fica só com quem o tem, o reparo tenta de novo a cada volta, e o estado o conta.

// errMudanca é a falta de um servidor que só faz diferença até isso acabar.
var errMudanca = fmt.Errorf("a mudança de servidores ainda não terminou: %w", errQuorum)

type distribuicao struct {
	Config string `json:"config"`
	ID     string `json:"id"` // muda com a pasta de dados e com a lista de servidores
	// Viu tem o ID de cada servidor no começo da última volta completa.
	Viu map[string]string `json:"viu"`
}

func (c *Cluster) lerDistribuicao() error {
	v := strings.Fields(string(c.arm.estado("distribuicao")))
	if len(v) < 2 || v[0] != c.config() {
		v = []string{c.config(), hexAleatorio(8)}
		if err := c.arm.gravarEstado("distribuicao", []byte(strings.Join(v, " "))); err != nil {
			return err
		}
	}
	c.distID = v[1]
	c.distribuido.Store(len(v) > 2)
	return nil
}

func (c *Cluster) distribuicaoLocal() distribuicao {
	d := distribuicao{Config: c.config(), ID: c.distID}
	if v := c.viu.Load(); v != nil {
		d.Viu = *v
	}
	return d
}

// distribuicoes consulta todos os servidores. Devolve nil se algum não responder
// ou usar outra lista.
func (c *Cluster) distribuicoes(ctx context.Context) map[string]distribuicao {
	r := make([]distribuicao, len(c.nos))
	es := make([]error, len(c.nos))
	var wg sync.WaitGroup
	for i, n := range c.nos {
		if n.local {
			r[i] = c.distribuicaoLocal()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			es[i] = c.pedirJSON(ctx, n, "GET", "/i/distribuicao", nil, nil, &r[i])
		}()
	}
	wg.Wait()
	ds := map[string]distribuicao{}
	for i, n := range c.nos {
		if es[i] != nil || r[i].Config != c.config() {
			return nil
		}
		ds[n.url] = r[i]
	}
	return ds
}

// terminarVolta anota uma volta completa do reparo, começada com inicio.
func (c *Cluster) terminarVolta(ctx context.Context, inicio map[string]distribuicao) {
	if inicio == nil {
		return
	}
	viu := map[string]string{}
	for u, d := range inicio {
		viu[u] = d.ID
	}
	c.viu.Store(&viu)
	c.conferirDistribuicao(ctx)
}

func (c *Cluster) conferirDistribuicao(ctx context.Context) {
	if c.distribuido.Load() {
		return
	}
	ds := c.distribuicoes(ctx)
	if ds == nil {
		return
	}
	minha := ds[c.eu.url].Viu
	for u, d := range ds {
		if minha[u] != d.ID { // a última volta não contou: não espera a próxima, que pode demorar
			c.pedirReparo()
			break
		}
	}
	for _, d := range ds {
		if d.Viu[c.eu.url] != c.distID {
			return
		}
	}
	if err := c.arm.gravarEstado("distribuicao", []byte(c.config()+" "+c.distID+" sim")); err != nil {
		slog.Error("não foi possível anotar o fim da distribuição", "erro", err)
		return
	}
	c.distribuido.Store(true)
	slog.Info("todos os registros chegaram aos servidores certos")
}

func (c *Cluster) esperarDistribuicao(ctx context.Context, cada time.Duration) {
	for !c.distribuido.Load() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(cada):
			c.conferirDistribuicao(ctx)
		}
	}
}

// nula devolve o registro da versão "null" de um objeto, que pode ser uma
// exclusão. Durante a mudança, ela pode ainda ser o vigente de algum servidor
// que não recebeu o que foi gravado depois.
func (c *Cluster) nula(ctx context.Context, b, k string) (*Meta, error) {
	if c.unico() || c.distribuido.Load() {
		return c.registro(ctx, bVersoes, chaveVersao(b, k, vidNulo))
	}
	falhou := false
	ch := make(chan resMeta, len(c.nos))
	for _, n := range c.nos {
		go func() {
			m, err := c.noMeta(ctx, n, b, k)
			ch <- resMeta{m, err}
		}()
	}
	var vig *Meta
	var antigos []*Meta
	for range c.nos {
		x := <-ch
		if x.err != nil {
			falhou = true
		}
		vig = maisNovo(vig, x.m)
		if x.m.vivo() && x.m.Vid == "" {
			antigos = append(antigos, x.m)
		}
	}
	// Nesta ordem: se ele virar versão no meio, uma das duas leituras o vê.
	r, err := c.registro(ctx, bVersoes, chaveVersao(b, k, vidNulo))
	if err != nil && (r != nil || !errors.Is(err, errMudanca)) {
		return nil, err
	}
	for _, m := range antigos {
		if m == vig || m.viraNula(vig) {
			r = maisNovo(r, m.comoVersao())
		}
	}
	if r == nil && (falhou || err != nil) {
		return nil, errMudanca
	}
	return r, nil
}

// mesmaLista diz se todos os servidores estão no ar com a mesma lista. Vale
// também para os desatualizados.
func (c *Cluster) mesmaLista(ctx context.Context) bool {
	for _, e := range c.estados(ctx) {
		if !e.NoAr || e.Config != c.config() {
			return false
		}
	}
	return true
}
