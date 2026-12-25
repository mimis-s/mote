package logger

import (
	"os"

	"golang.org/x/sys/windows"
)

// 只检查当前控制台是否已启用 ANSI 转义，不修改进程共享的控制台模式。
func supportsColor(file *os.File) bool {
	var mode uint32
	return windows.GetConsoleMode(windows.Handle(file.Fd()), &mode) == nil &&
		mode&windows.ENABLE_VIRTUAL_TERMINAL_PROCESSING != 0
}
