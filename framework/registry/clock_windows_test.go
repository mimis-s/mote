package registry

import (
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Windows 的普通时钟在两次读取间可能没有跳动。仅在压测采样时读取高精度计数器。
func init() {
	kernel := windows.NewLazySystemDLL("kernel32.dll")
	freq := kernel.NewProc("QueryPerformanceFrequency")
	counter := kernel.NewProc("QueryPerformanceCounter")
	var hz int64
	if ok, _, _ := freq.Call(uintptr(unsafe.Pointer(&hz))); ok == 0 || hz <= 0 {
		return
	}
	sampleTime = func() time.Duration {
		var value int64
		counter.Call(uintptr(unsafe.Pointer(&value)))
		return time.Duration(value/hz)*time.Second + time.Duration(value%hz)*time.Second/time.Duration(hz)
	}
}
