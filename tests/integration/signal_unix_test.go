//go:build !windows

package integration

import (
	"io"
	"os/exec"
	"syscall"
	"testing"
)

// 模拟容器终止时发给 Player 进程的信号。
func prepareStop(t *testing.T, cmd *exec.Cmd, _ io.Closer) func() {
	return func() { must(t, cmd.Process.Signal(syscall.SIGTERM)) }
}
