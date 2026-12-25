//go:build !windows

package logger

import (
	"os"

	"golang.org/x/term"
)

func supportsColor(file *os.File) bool {
	return term.IsTerminal(int(file.Fd()))
}
