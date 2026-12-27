package main

import (
	"context"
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
