package sync

import (
	"context"
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// countingListStore 在 metaMemStore.ListAll 外加一层计数，用来证明 --limit
// 提前返回后不会排空/读完整源端 listing。
type countingListStore struct {
	*metaMemStore
	listed atomic.Int64
}

func (s *countingListStore) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan object.Object, error) {
	in, err := s.metaMemStore.ListAll(ctx, prefix, marker, followLink)
	if err != nil {
		return nil, err
	}
	out := make(chan object.Object)
	go func() {
		defer close(out)
		for o := range in {
			s.listed.Add(1)
			select {
			case out <- o:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// TestLimitStopsListingEarly 验证 startSingleProducer/listAll 使用的 context
// 会被取消：--limit=1 时只读 channel 缓冲附近的少数对象，不会为清理 goroutine
// 把整个源端 listing 排空。修复前 cleanup 会 for range srckeys 直到源端结束。
func TestLimitStopsListingEarly(t *testing.T) {
	os.Args = []string{}
	const total = 20000
	src := newMetaMemStore("limit-cancel-src")
	for i := 0; i < total; i++ {
		src.put(t, fmt.Sprintf("k%05d", i), "x", "text/plain", nil)
	}
	dst := newMetaMemStore("limit-cancel-dst")
	counting := &countingListStore{metaMemStore: src}

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: 1, MaxSize: math.MaxInt64, Quiet: true}
	done := make(chan error, 1)
	go func() { done <- Sync(counting, dst, cfg) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("sync: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Sync with --limit did not return: listing cleanup still waits for the whole source")
	}
	if got := counting.listed.Load(); got >= total {
		t.Fatalf("--limit=1 still listed the entire source: listed=%d total=%d", got, total)
	}
}
