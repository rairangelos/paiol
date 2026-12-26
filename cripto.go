package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
)

// Os dados são cifrados em blocos de 64 KiB com AES-256-GCM. Cada objeto tem
// uma chave própria e aleatória, guardada cifrada pela chave mestra. O número
// do bloco e a marca de "último bloco" fazem parte do nonce: trocar a ordem,
// cortar ou alterar qualquer byte é detectado na leitura.
const (
	tamBloco    = 64 << 10
	tamTag      = 16
	tamBlocoCif = tamBloco + tamTag
)

var errCorrompido = errors.New("dados corrompidos")

func aleatorio(n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}

func hexAleatorio(n int) string { return hex.EncodeToString(aleatorio(n)) }

func hmac256(chave []byte, s string) []byte {
	h := hmac.New(sha256.New, chave)
	h.Write([]byte(s))
	return h.Sum(nil)
}

func sha256hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// derivar cria uma subchave por finalidade a partir da chave mestra.
func derivar(mestra []byte, uso string) []byte { return hmac256(mestra, "paiol/v1/"+uso) }

func novoGCM(chave []byte) cipher.AEAD {
	b, err := aes.NewCipher(chave)
	if err != nil {
		panic(err)
	}
	g, err := cipher.NewGCM(b)
	if err != nil {
		panic(err)
	}
	return g
}

// embrulhar cifra um segredo curto; o contexto amarra o resultado ao seu dono.
func embrulhar(kek, dado []byte, contexto string) []byte {
	g := novoGCM(kek)
	nonce := aleatorio(g.NonceSize())
	return g.Seal(nonce, nonce, dado, []byte(contexto))
}

func desembrulhar(kek, dado []byte, contexto string) ([]byte, error) {
	g := novoGCM(kek)
	if len(dado) < g.NonceSize() {
		return nil, errCorrompido
	}
	r, err := g.Open(nil, dado[:g.NonceSize()], dado[g.NonceSize():], []byte(contexto))
	if err != nil {
		return nil, errCorrompido
	}
	return r, nil
}

func nonceBloco(i int64, ultimo bool) []byte {
	n := make([]byte, 12)
	binary.BigEndian.PutUint64(n, uint64(i))
	if ultimo {
		n[11] = 1
	}
	return n
}

func numBlocos(tam int64) int64 { return (tam + tamBloco - 1) / tamBloco }

func tamCifrado(tam int64) int64 { return tam + numBlocos(tam)*tamTag }
