package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Caos na mudança de servidores: gravações, exclusões, leituras e mudanças de
// balde enquanto a lista troca, com um servidor falhando. Confere, durante e
// depois, que nada confirmado se perde nem volta (veja distribuicao.go). Com
// semente par, o balde tem trava de objetos, e parte das versões é travada antes
// e durante a troca: nenhuma delas sai nem perde a trava. Com semente múltipla de
// 4, um servidor é retirado com o que falhou nele, em parte com o balde suspenso, e
// só volta depois da trava, também com conteúdo já trocado nos outros. No fim os outros saem, um a um, e a travada continua em
// todos os donos.
//
// A suíte normal dá três voltas por caso, um passo de cada vez e com semente fixa.
// A longa repete com outras sementes, e também com tudo ao mesmo tempo:
//
//	PAIOL_CAOS=40 go test -race -run TestCaos -timeout 2h .
//	PAIOL_CAOS_SEMENTE=17 repete, um passo de cada vez, uma rodada que falhou

type objCaos struct {
	k, vid, texto string
	tentou        bool // alguém já quis apagá-la de vez
	vezes         int  // quantos
	apagou        bool // e ouviu que conseguiu
	ate           int64
	guarda        bool   // ate e guarda: a trava já confirmada
	sobra         string // o que falhou no retirado, antes da trava
	seq           int64  // qual conteúdo da "null" foi travado
}

func (o *objCaos) travado() bool { return o.ate > 0 || o.guarda }

type caos struct {
	t        *testing.T
	g        *grupo
	modo     string
	travas   bool // o balde "bal" tem trava de objetos
	volta    bool // o servidor 1 saiu e voltou com o que falhou nele
	nome     string
	para     []int
	nos      []*noTeste
	ruim     int          // posição, em nos, do que falha; -1 = nenhum
	reinicio sync.RWMutex // quem usa o ruim por dentro o segura no ar

	mu     sync.Mutex
	objs   []*objCaos
	marcas map[string]bool            // mudanças de balde confirmadas
	soltos map[string]map[string]bool // balde sem versões: o que cada chave pode ter
	velhos map[string]map[string]bool // o que ainda se pode ler no meio da troca, se quem sabia do novo saiu da lista
}

func copiasDe(l []int) int { return min(3, len(l)) }

func (x *caos) falhou(f string, a ...any) {
	x.t.Helper()
	x.t.Errorf(x.nome+": "+f, a...)
}

// lento falha em parte dos pedidos; às vezes, depois de fazer o que foi pedido.
func (x *caos) lento(sorte func(int) int) *func(http.ResponseWriter, *http.Request) bool {
	lig := x.g.ligado[x.para[x.ruim]]
	f := func(w http.ResponseWriter, r *http.Request) bool {
		s := sorte(100)
		if s >= 25 {
			return false
		}
		if c := lig.Load(); s%2 == 0 && r.Method == "POST" && c != nil {
			c.manipuladorInterno().ServeHTTP(httptest.NewRecorder(), r)
		}
		http.Error(w, "lento", 500)
		return true
	}
	return &f
}

// novoCaos grava o que existe antes da troca e troca a lista.
func novoCaos(t *testing.T, modo, nome string, travas, volta bool, de, para []int, r *rand.Rand) *caos {
	t.Helper()
	ctx := context.Background()
	x := &caos{t: t, g: novoGrupo(t, 5), modo: modo, travas: travas, volta: volta && len(de) > 1, nome: nome, para: para, ruim: -1, marcas: map[string]bool{}, soltos: map[string]map[string]bool{}, velhos: map[string]map[string]bool{}}
	nos := x.g.ligar(copiasDe(de), de...)
	if err := errors.Join(nos[0].criarBaldeNome(ctx, "bal"), nos[0].criarBaldeNome(ctx, "solto")); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		k, s := fmt.Sprint("antigo", i), fmt.Sprint("de antes ", i)
		nos[0].por(t, k, s)
		x.objs = append(x.objs, &objCaos{k: k, vid: vidNulo, texto: s})
	}
	var sobras, velhas []*objCaos
	if x.volta {
		for j := 0; len(velhas) < 6; j++ {
			o := &objCaos{k: fmt.Sprint("velha", j), vid: vidNulo, texto: "de antes", sobra: "nada: só ficou velho"}
			if slices.Contains(nos[1].c.donos("bal", o.k), nos[1].c.eu) {
				nos[0].por(t, o.k, "velha")
				velhas = append(velhas, o)
			}
		}
		assentar(t, nos)
		outros := append([]*noTeste{nos[0]}, nos[2:]...)
		ops := []string{"gravar", "apagar", "apagar a null", "gravar e apagar a null"}
		for i, op := range append(ops, ops...) {
			if i == len(ops) {
				versionar(t, nos, versSuspenso)
			}
			for j := 0; len(sobras) < 3*(i+1); j++ {
				o := &objCaos{k: fmt.Sprint("sobra", i, "-", j), vid: vidNulo, texto: "de antes", sobra: op}
				if !slices.Contains(nos[1].c.donos("bal", o.k), nos[1].c.eu) {
					continue
				}
				nos[0].por(t, o.k, o.texto)
				nos[1].falhar(t, outros, op, o.k)
				sobras = append(sobras, o)
			}
		}
		de = append([]int{de[0]}, de[2:]...)
		nos = x.g.ligar(copiasDe(de), de...)
		for _, o := range velhas { // trocado enquanto ele estava fora
			nos[0].por(t, o.k, o.texto)
		}
		sobras = append(sobras, velhas...)
	}
	if versionar(t, nos, versAtivo); travas {
		travarBalde(t, nos, RegraTrava{})
	}
	for i := range 16 {
		k, s := fmt.Sprint("k", i%6), fmt.Sprint("versão ", i)
		x.objs = append(x.objs, &objCaos{k: k, vid: nos[i%len(nos)].por(t, k, s), texto: s})
	}
	for i := range 2 {
		nos[0].apagar(t, fmt.Sprint("k", i), "")
	}
	if travas { // com um servidor só, os de antes do versionamento continuam sem Vid
		for i, o := range x.objs {
			x.travar(nos[0], o, []string{modoConf, "guarda", "", ""}[i%4], 48*time.Hour)
		}
	}
	for i, o := range sobras {
		x.travar(nos[0], o, []string{modoConf, "guarda"}[i%2], 48*time.Hour)
		m, err := nos[0].lerObjeto(ctx, "bal", o.k, o.vid)
		if err != nil {
			t.Fatal(o.k, err)
		}
		o.seq = m.seq()
	}
	x.objs = append(x.objs, sobras...)
	for _, o := range velhas {
		x.objs = append(x.objs, &objCaos{k: o.k, vid: nos[0].por(t, o.k, "nova"), texto: "nova"})
	}
	for i := range 12 {
		k := fmt.Sprint("s", i)
		if err := nos[0].c.gravar(ctx, &Meta{B: "solto", K: k}, strings.NewReader(k), int64(len(k)), nil); err != nil {
			t.Fatal(err)
		}
		x.soltos[k] = map[string]bool{k: true}
	}
	if len(de) > 1 {
		assentar(t, nos)
		if modo != "morto" && len(de) > 2 { // a lista muda antes de o reparo entregar o que um deles perdeu
			nos[1].fora.Store(true)
			for i := range 6 {
				k, s := fmt.Sprint("k", i), fmt.Sprint("às pressas ", i)
				x.objs = append(x.objs, &objCaos{k: k, vid: nos[0].por(t, k, s), texto: s})
			}
			if travas { // uma trava nova, uma guarda e um prazo estendido que ele não viu
				x.travar(nos[0], x.objs[6], modoConf, 72*time.Hour)
				x.travar(nos[0], x.objs[8], modoConf, 72*time.Hour)
				x.travar(nos[0], x.objs[10], "guarda", 0)
			}
			for i := range 4 {
				k := fmt.Sprint("s", i)
				x.passoSolto(nos[0], k, "", i%2 == 0)
				if len(para) < len(de) {
					x.velhos[k] = map[string]bool{k: true}
				}
			}
			nos[1].fora.Store(false)
		}
	}
	x.nos = x.g.ligar(copiasDe(para), para...)
	if r.Intn(4) > 0 { // o reparo leva os baldes primeiro, e pode ter parado aí
		for _, b := range []string{"bal", "solto"} {
			m := x.nos[0].c.emTodos(ctx, bBaldes, b)
			for _, n := range x.nos {
				if err := n.c.arm.confirmar(m); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	switch modo {
	case "lento", "reinicia":
		x.ruim = 0
	case "morto":
		x.ruim = len(para) - 1
		x.nos[x.ruim].fora.Store(true)
	}
	return x
}

// travar põe uma trava antes da troca, quando nada pode falhar.
func (x *caos) travar(n *noTeste, o *objCaos, modo string, prazo time.Duration) {
	x.t.Helper()
	switch modo {
	case modoConf:
		o.ate = daqui(prazo)
		n.travar(x.t, o.k, o.vid, reterAte(modoConf, o.ate, false))
	case "guarda":
		o.guarda = true
		n.travar(x.t, o.k, o.vid, guarda("ON"))
	}
}

// passoTrava trava uma versão, ou tenta encurtar o prazo dela.
func (x *caos) passoTrava(n *noTeste, o *objCaos, r *rand.Rand) {
	ctx := context.Background()
	x.mu.Lock()
	antes := o.ate
	x.mu.Unlock()
	switch r.Intn(4) {
	case 0:
		if n.c.mudarTrava(ctx, "bal", o.k, o.vid, guarda("ON")) == nil {
			x.mu.Lock()
			o.guarda = true
			x.mu.Unlock()
		}
	case 1:
		if n.c.mudarTrava(ctx, "bal", o.k, o.vid, reterAte(modoConf, daqui(time.Hour), true)) == nil && antes > 0 {
			x.falhou("encurtou %s/%s", o.k, o.vid)
		}
	default:
		ate := daqui(time.Duration(48+r.Intn(48)) * time.Hour)
		if n.c.mudarTrava(ctx, "bal", o.k, o.vid, reterAte(modoConf, ate, false)) == nil {
			x.mu.Lock()
			o.ate = max(o.ate, ate)
			x.mu.Unlock()
		}
	}
}

// conferirTravas confere que as travadas estão lá, com a trava, e não saem.
func (x *caos) conferirTravas(n *noTeste) {
	ctx := context.Background()
	for _, o := range x.objs {
		if !o.travado() {
			continue
		}
		if s := n.le(o.k, o.vid); s != o.texto {
			x.falhou("%s: %s/%s está travada e tem %q, esperava %q (sobra de %s)", n.c.eu.url, o.k, o.vid, s, o.texto, o.sobra)
			continue
		}
		m, err := n.lerObjeto(ctx, "bal", o.k, o.vid)
		if err != nil {
			x.falhou("%s: %s/%s: %v", n.c.eu.url, o.k, o.vid, err)
			continue
		}
		if o.seq != 0 && m.seq() != o.seq {
			x.falhou("%s: %s: a null é outra", n.c.eu.url, o.k)
		}
		if q := noDisco(x.t, x.nos, o.k, o.vid, m.seq()); q < x.g.copias {
			x.falhou("%s/%s está travada e tem %d cópias, esperava %d (sobra de %s)", o.k, o.vid, q, x.g.copias, o.sobra)
		}
		t, err := n.c.travaDe(ctx, m)
		if err != nil || o.ate > 0 && (t.Modo != modoConf || t.Ate < o.ate) || o.guarda && t.Guarda != "ON" || t.Apagada {
			x.falhou("%s: %s/%s perdeu a trava: %+v (%v), esperava até %d, guarda %v", n.c.eu.url, o.k, o.vid, t, err, o.ate, o.guarda)
		}
		if s := n.exclui(o.k, o.vid, true); s != "AccessDenied" {
			x.falhou("%s: apagar %s/%s travada: %q", n.c.eu.url, o.k, o.vid, s)
		}
	}
}

// passo faz uma operação qualquer em n. dono separa as chaves sem versões: cada
// uma só é mudada por um de cada vez, para se saber o que ela deve ter.
func (x *caos) passo(n *noTeste, r *rand.Rand, id string, dono, donos int) {
	ctx := context.Background()
	x.mu.Lock()
	o := x.objs[r.Intn(len(x.objs))]
	x.mu.Unlock()
	if x.travas && r.Intn(5) == 0 {
		x.passoTrava(n, o, r)
		return
	}
	switch r.Intn(10) {
	case 0, 1: // apagar uma versão de vez
		x.mu.Lock()
		o.tentou = true
		o.vezes++
		travado := o.travado()
		x.mu.Unlock()
		m, err := n.apagarObjeto(ctx, "bal", o.k, o.vid, false)
		x.mu.Lock()
		so := o.vezes == 1
		o.apagou = o.apagou || err == nil && (m != nil || o.sobra == "") // antes do reparo, a sobra pode esconder a travada
		x.mu.Unlock()
		if err == nil && m == nil && so && o.sobra == "" {
			x.falhou("disse que %s/%s não existe", o.k, o.vid)
		}
		if err == nil && travado && (m != nil || o.sobra == "") {
			x.falhou("apagou %s/%s, travada", o.k, o.vid)
		}
	case 2, 3:
		m := &Meta{B: "bal", K: o.k}
		if n.c.gravar(ctx, m, strings.NewReader(id), int64(len(id)), nil) == nil && m.Vid != "" {
			x.mu.Lock()
			x.objs = append(x.objs, &objCaos{k: o.k, vid: m.Vid, texto: id})
			x.mu.Unlock()
		}
	case 4: // só esconde
		n.apagarObjeto(ctx, "bal", o.k, "", false)
	case 5, 6:
		k := r.Intn(12/donos)*donos + dono
		x.passoSolto(n, fmt.Sprint("s", k), id, r.Intn(3) == 0)
	case 7:
		if n.mudarBalde(ctx, "bal", func(b *Balde) { b.Cors = append(b.Cors, RegraCors{ID: id}) }, nil, 0) == nil {
			x.mu.Lock()
			x.marcas[id] = true
			x.mu.Unlock()
		}
	default:
		x.mu.Lock()
		antes, travado := o.apagou, o.travado()
		x.mu.Unlock()
		s := n.le(o.k, o.vid)
		x.mu.Lock()
		tentou := o.tentou
		x.mu.Unlock()
		if o.sobra == "" && (!tentou || travado) && s != o.texto && s != "ServiceUnavailable" || antes && s == o.texto {
			x.falhou("leu %q em %s/%s, tentou %v, apagou %v", s, o.k, o.vid, tentou, antes)
		}
	}
}

func (x *caos) passoSolto(n *noTeste, k, texto string, apaga bool) {
	ctx := context.Background()
	var err error
	if apaga {
		texto = ""
		err = n.c.apagar(ctx, "solto", k)
	} else {
		if texto == "" {
			texto = "outro " + k
		}
		err = n.c.gravar(ctx, &Meta{B: "solto", K: k}, strings.NewReader(texto), int64(len(texto)), nil)
	}
	x.mu.Lock()
	if err == nil {
		x.soltos[k] = map[string]bool{}
		delete(x.velhos, k)
	}
	x.soltos[k][texto] = true
	x.mu.Unlock()
	x.conferirSolto(n, k, true)
}

func (x *caos) conferirSolto(n *noTeste, k string, vale503 bool) {
	ctx := context.Background()
	s := ""
	m, err := n.c.ler(ctx, "solto", k)
	if err == nil {
		var l *leitor
		if l, err = n.c.abrir(ctx, m, 0, m.Tam); err == nil {
			var b []byte
			b, err = io.ReadAll(l)
			l.Close()
			s = string(b)
		}
	}
	if vale503 && err != nil && !errors.Is(err, errNaoExiste) {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if err != nil && !errors.Is(err, errNaoExiste) || !x.soltos[k][s] && !(vale503 && x.velhos[k][s]) {
		x.falhou("%s tem %q (%v), esperava um de %v", k, s, err, x.soltos[k])
	}
}

// reiniciar tira o servidor ruim do ar e o religa, com os mesmos dados.
func (x *caos) reiniciar(parado func()) {
	n := x.nos[x.ruim]
	n.fora.Store(true)
	x.reinicio.Lock()
	parado()
	x.g.religar(x.para[x.ruim])
	x.reinicio.Unlock()
	n.fora.Store(false)
}

// umPorVez sorteia tudo com r: a mesma semente dá os mesmos passos.
func (x *caos) umPorVez(r *rand.Rand) {
	ctx := context.Background()
	if x.modo == "lento" {
		var mu sync.Mutex
		s := rand.New(rand.NewSource(r.Int63()))
		x.nos[x.ruim].filtro.Store(x.lento(func(n int) int { mu.Lock(); defer mu.Unlock(); return s.Intn(n) }))
	}
	for i := range 120 {
		n := x.nos[r.Intn(len(x.nos))]
		vivo := !n.fora.Load()
		switch y := r.Intn(12); {
		case y == 0 && vivo:
			n.c.reparar(ctx)
		case y == 1 && vivo:
			n.c.conferirDistribuicao(ctx)
		case y == 2 && x.modo == "reinicia":
			if ruim := x.nos[x.ruim]; !ruim.fora.Load() {
				ruim.fora.Store(true) // os próximos passos correm sem ele
			} else {
				x.reiniciar(func() {})
			}
		case vivo:
			x.passo(n, r, fmt.Sprint("passo ", i), 0, 1)
		}
		if x.t.Failed() {
			return
		}
	}
}

func (x *caos) tudoJunto() {
	ctx := context.Background()
	if x.modo == "lento" {
		x.nos[x.ruim].filtro.Store(x.lento(rand.Intn))
	}
	fim := make(chan struct{})
	var fundo, gente sync.WaitGroup
	for i, n := range x.nos {
		if x.modo == "morto" && i == x.ruim {
			continue
		}
		fundo.Add(1)
		go func() {
			defer fundo.Done()
			for {
				select {
				case <-fim:
					return
				case <-time.After(time.Duration(rand.Intn(15)) * time.Millisecond):
				}
				x.reinicio.RLock()
				n.c.reparar(ctx)
				x.reinicio.RUnlock()
			}
		}()
	}
	if x.modo == "reinicia" {
		fundo.Add(1)
		go func() {
			defer fundo.Done()
			for range 4 {
				time.Sleep(time.Duration(rand.Intn(40)) * time.Millisecond)
				x.reiniciar(func() { time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond) })
			}
		}()
	}
	const W = 6
	for w := range W {
		var usar []*noTeste
		for i, n := range x.nos {
			if i != x.ruim {
				usar = append(usar, n)
			}
		}
		gente.Add(1)
		go func() {
			defer gente.Done()
			r := rand.New(rand.NewSource(rand.Int63()))
			for i := range 25 {
				x.passo(usar[(w+i)%len(usar)], r, fmt.Sprint("tarefa ", w, "-", i), w, W)
			}
		}()
	}
	gente.Wait()
	close(fim)
	fundo.Wait()
}

// semOrfaos tira o que a falha entre levar o conteúdo e confirmá-lo deixa.
func semOrfaos(nos []*noTeste) {
	for _, n := range nos {
		ontem := time.Now().Add(-25 * time.Hour)
		filepath.WalkDir(filepath.Join(n.c.arm.dir, "blobs"), func(p string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				os.Chtimes(p, ontem, ontem)
			}
			return nil
		})
		n.c.arm.limparOrfaos()
	}
}

func (x *caos) conferir() {
	t, ctx := x.t, context.Background()
	t.Helper()
	switch x.modo {
	case "morto":
		// Fora por dias demais, ele só volta vazio. Os outros já lembram as
		// exclusões há mais tempo do que elas costumam durar.
		for i, n := range x.nos {
			if i != x.ruim {
				n.c.reparar(ctx)
				n.envelhecer(t, 11)
			}
		}
		for range 2 {
			for i, n := range x.nos {
				if i != x.ruim {
					n.c.reparar(ctx)
				}
			}
		}
		x.g.pastas[x.para[x.ruim]] = t.TempDir()
		x.reiniciar(func() {})
	case "reinicia":
		if x.nos[x.ruim].fora.Load() {
			x.reiniciar(func() {})
		}
	case "lento":
		x.nos[x.ruim].filtro.Store(nil)
	}
	assentar(t, x.nos)
	vistas := map[string]bool{}
	for _, o := range x.objs {
		if o.vid != vidNulo && !o.tentou {
			if q := noDisco(t, x.nos, o.k, o.vid, seqDoVid(o.vid)); q < x.g.copias {
				x.falhou("%s/%s tem %d cópias, esperava %d", o.k, o.vid, q, x.g.copias)
			}
		}
		if !vistas[o.k] {
			vistas[o.k] = true
			concorda(t, x.nos, o.k)
		}
	}
	for i, n := range x.nos {
		n.baldes.tirar("bal")
		for _, o := range x.objs {
			s := n.le(o.k, o.vid)
			if o.apagou && s != "NoSuchVersion" || !o.tentou && s != o.texto || s != o.texto && s != "NoSuchVersion" {
				x.falhou("servidor %d: %s/%s tem %q, esperava %q (tentou apagar %v, apagou %v)", i, o.k, o.vid, s, o.texto, o.tentou, o.apagou)
			}
		}
		for k := range x.soltos {
			x.conferirSolto(n, k, false)
		}
		l, _, _ := n.lista(t, "", "", "", "", 10000)
		for _, o := range x.objs {
			tem := slices.ContainsFunc(l, func(s string) bool { return strings.TrimRight(s, "*-") == o.k+" "+o.vid })
			if !o.tentou && !tem || o.apagou && tem {
				x.falhou("servidor %d: %s/%s na lista de versões: %v", i, o.k, o.vid, tem)
			}
		}
		x.conferirTravas(n)
		if q := n.c.perdidos.Load(); q != 0 {
			x.falhou("servidor %d: %d sem cópia boa", i, q)
		}
	}
	b, err := x.nos[0].lerBalde(ctx, "bal")
	if err != nil {
		t.Fatal(x.nome, err)
	}
	if x.travas != (b.Trava != nil) {
		x.falhou("trava do balde: %v", b.Trava)
	}
	for id := range x.marcas {
		if !slices.ContainsFunc(b.Cors, func(c RegraCors) bool { return c.ID == id }) {
			x.falhou("mudança de balde perdida: %s", id)
		}
	}
	semOrfaos(x.nos)
	integro(t, x.nos)
	// Feita a mudança, qualquer um pode cair.
	x.nos[0].fora.Store(true)
	for _, o := range x.objs {
		if s := x.nos[1].le(o.k, o.vid); !o.tentou && s != o.texto {
			x.falhou("sem o primeiro: %s/%s tem %q", o.k, o.vid, s)
		}
	}
	x.conferirTravas(x.nos[1])
	x.nos[0].fora.Store(false)
	if !x.volta {
		return
	}
	for l := slices.Clone(x.para); len(l) > 2; { // ficam o que voltou e um outro
		i := slices.IndexFunc(l, func(s int) bool { return s != 1 })
		l = slices.Delete(l, i, i+1)
		x.nos = x.g.ligar(copiasDe(l), l...)
		assentar(t, x.nos)
		for _, n := range x.nos {
			x.conferirTravas(n)
		}
	}
	semOrfaos(x.nos)
	integro(t, x.nos)
}

func TestCaos(t *testing.T) {
	voltas, _ := strconv.Atoi(os.Getenv("PAIOL_CAOS"))
	unica, _ := strconv.Atoi(os.Getenv("PAIOL_CAOS_SEMENTE"))
	for _, m := range []struct{ de, para []int }{
		{[]int{0}, []int{0, 1, 2}},
		{[]int{0, 1, 2}, []int{0, 1, 2, 3, 4}},
		{[]int{0, 1, 2, 3, 4}, []int{0, 1, 2, 3}},
		{[]int{0, 1, 2, 3}, []int{0, 1, 2}},
	} {
		for _, modo := range []string{"normal", "lento", "reinicia", "morto"} {
			t.Run(fmt.Sprintf("%d-%d/%s", len(m.de), len(m.para), modo), func(t *testing.T) {
				rodada := func(semente int, junto bool) {
					ok := t.Run(fmt.Sprintf("semente %d junto %v", semente, junto), func(t *testing.T) {
						r := rand.New(rand.NewSource(int64(semente)))
						x := novoCaos(t, modo, fmt.Sprint(semente), semente%2 == 0, semente%4 == 0, m.de, m.para, r)
						if junto {
							x.tudoJunto()
						} else {
							x.umPorVez(r)
						}
						if !t.Failed() {
							x.conferir()
						}
					})
					if !ok {
						t.FailNow()
					}
				}
				if unica > 0 {
					rodada(unica, false)
					return
				}
				rodada(1, false)
				rodada(2, false)
				rodada(4, false)
				for i := range voltas {
					rodada(i+5, false)
					rodada(i+5, true)
				}
			})
		}
	}
}
