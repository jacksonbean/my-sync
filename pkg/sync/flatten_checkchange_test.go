package sync

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

type shiftedHeadStore struct {
	*metaMemStore
	delta time.Duration
}

type shiftedHeadObj struct {
	object.Object
	mtime time.Time
}

func (o *shiftedHeadObj) Mtime() time.Time { return o.mtime }

func (s *shiftedHeadStore) Head(ctx context.Context, key string) (object.Object, error) {
	o, err := s.metaMemStore.Head(ctx, key)
	if err != nil {
		return nil, err
	}
	return &shiftedHeadObj{Object: o, mtime: o.Mtime().Add(s.delta)}, nil
}

// TestFlattenCheckChangeRejectsSourceChange 验证 --flatten 下 --check-change
// 会真正生效：复制期间源端 mtime 变了（listing 与复制后的 Head 不一致）必须记 failed。
func TestFlattenCheckChangeRejectsSourceChange(t *testing.T) {
	src := newMetaMemStore("flatcc-src")
	src.put(t, "dir/a.dat", "aaa", "text/plain", nil)
	changedSrc := &shiftedHeadStore{metaMemStore: src, delta: time.Hour}
	dst := newMetaMemStore("flatcc-dst")
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, Quiet: true,
		Flatten: true, CheckChange: true,
	}
	err := flattenOnly(changedSrc, dst, cfg)
	if err == nil {
		t.Fatalf("flatten --check-change should fail when source changed during copy, got: %v", err)
	}
	if !strings.Contains(err.Error(), "failed to handle") {
		t.Fatalf("unexpected flatten error: %v", err)
	}
}
