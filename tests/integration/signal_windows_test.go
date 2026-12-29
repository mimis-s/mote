package integration

import (
	"errors"
	"io"
	"os/exec"
	"syscall"
	"testing"

	"golang.org/x/sys/windows"
)

// 将测试子进程放入独立进程组，Ctrl+Break 只发给该组。
func prepareStop(t *testing.T, cmd *exec.Cmd, input io.Closer) func() {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP}
	return func() {
		err := windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, uint32(cmd.Process.Pid))
		if errors.Is(err, windows.ERROR_INVALID_HANDLE) {
			t.Log("无控制台，关闭输入流触发运行上下文取消")
			must(t, input.Close())
			return
		}
		must(t, err)
	}
}
