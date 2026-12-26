package main

import (
	"os"

	"golang.org/x/sys/unix"
)

// soltarCache tira da memória o trecho que a mudança de disco leu ou gravou.
// Sem isso, mover arquivos parados expulsaria do cache os que estão em uso.
func soltarCache(f *os.File, de, tam int64) {
	unix.Fadvise(int(f.Fd()), de, tam, unix.FADV_DONTNEED)
}
