package sync

import (
	"math"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestHierarchicalListingErrorDoesNotLeakWorkers 验证 --list-threads > 1 的
// 层级 listing 出错 abort 后，worker / commonPrefix 分发 / filter goroutine
// 都会退出。以前 producer 出错提前返回时既不排空 listing 流、也不关闭 tasks，
// 于是 worker 永远阻塞在 fetchTask、分发 goroutine 永远阻塞在 range commonPrefix。
func TestHierarchicalListingErrorDoesNotLeakWorkers(t *testing.T) {
	os.Args = []string{}
	src := newMetaMemStore("leak-hier-src")
	src.put(t, "a/one.dat", "aaa", "text/plain", nil)
	src.put(t, "a/two.dat", "bbb", "text/plain", nil)
	dst := newMetaMemStore("leak-hier-dst")
	failing := &failingListStore{metaMemStore: src}

	cfg := &Config{Threads: 1, ListThreads: 2, ListDepth: 2, Limit: -1, MaxSize: math.MaxInt64, Quiet: true}
	if err := Sync(failing, dst, cfg); err == nil {
		t.Fatal("hierarchical listing error must fail Sync, got nil")
	}

	leaked := []string{
		"pkg/sync.worker", "pkg/sync.listCommonPrefix", "pkg/sync.startProducer.func",
		"pkg/sync.filter", "pkg/sync.listAll.func", "ListAllWithDelimiter",
		"pkg/sync.prefetchGateRecords", "pkg/sync.passThroughObjects",
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		buf := make([]byte, 1<<20)
		stacks := string(buf[:runtime.Stack(buf, true)])
		var found string
		for _, fn := range leaked {
			if strings.Contains(stacks, fn) {
				found = fn
				break
			}
		}
		if found == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine still alive after hierarchical listing abort: %s\n%s", found, stacks)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
