//go:build !linux

package images

import (
	"os"
	"runtime/metrics"
	"syscall"
	"time"
)

func ownProgram() string {
	path, _ := os.Executable() // without a path the first decoder reports that it cannot start
	return path
}

func decoderAttributes() *syscall.SysProcAttr { return nil }

// limitMemory is weaker than the limit of the kernel on Linux: the decoder looks at its own memory,
// so a single large piece is there before it ends itself.
func limitMemory() {
	go func() {
		memory := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
		for ; ; time.Sleep(10 * time.Millisecond) {
			metrics.Read(memory)
			if memory[0].Value.Uint64()-memory[1].Value.Uint64() > decoderMemory {
				panic("the decoder took too much memory")
			}
		}
	}()
}
