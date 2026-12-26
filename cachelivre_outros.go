//go:build !linux

package main

import "os"

func soltarCache(*os.File, int64, int64) {}
