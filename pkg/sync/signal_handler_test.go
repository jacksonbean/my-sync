package sync

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

func countSignalHandlerGoroutines() int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "pkg/sync.installSignalHandler.func")
}

// TestSignalHandlerStopsAfterSync 验证每次 Sync 安装的 SIGINT/SIGTERM handler
// 在正常返回后会被移除，等待信号的 goroutine 也会退出。修复前每跑一次带
// checkpoint/db/gate/CSV 的 Sync 就残留一个 goroutine 和旧 handler。
func TestSignalHandlerStopsAfterSync(t *testing.T) {
	os.Args = []string{}
	before := countSignalHandlerGoroutines()
	for i := 0; i < 3; i++ {
		src, _ := object.CreateStorage("mem", "", "", "", "")
		dst, _ := object.CreateStorage("mem", "", "", "", "")
		if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
			t.Fatalf("put src: %s", err)
		}
		cfg := &Config{
			Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, Quiet: true,
			OutputFile: filepath.Join(t.TempDir(), "out.csv"),
		}
		if err := Sync(src, dst, cfg); err != nil {
			t.Fatalf("sync %d: %s", i, err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		after := countSignalHandlerGoroutines()
		if after <= before {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			t.Fatalf("signal handler goroutines remain after Sync: before=%d after=%d\n%s", before, after, buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}
