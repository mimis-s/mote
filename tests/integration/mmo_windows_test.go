package integration

import (
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Windows 的默认单调时钟在部分机器上只能分辨约半毫秒。
// 用系统性能计数器计量单次请求，差值转换为纳秒，框架仍然使用原有时钟。
func init() {
	newMeter = func() func() time.Duration {
		kernel := windows.NewLazySystemDLL("kernel32.dll")
		qpc := kernel.NewProc("QueryPerformanceCounter").Addr()
		freq := kernel.NewProc("QueryPerformanceFrequency").Addr()
		var hz, start, tick int64
		syscall.SyscallN(freq, uintptr(unsafe.Pointer(&hz)))
		syscall.SyscallN(qpc, uintptr(unsafe.Pointer(&start)))
		return func() time.Duration {
			syscall.SyscallN(qpc, uintptr(unsafe.Pointer(&tick)))
			return time.Duration((tick - start) * 1e9 / hz)
		}
	}
}
