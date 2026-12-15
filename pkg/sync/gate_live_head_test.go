package sync

import (
	"bytes"
	"context"
	"math"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// staleListingStore 让目标端 listing 返回过期的 mtime，同时 Head 返回实时值，
// 用来模拟“目标端在 listing 之后被应用改写”的大桶场景。
type staleListingStore struct {
	object.ObjectStorage
	listDelta time.Duration
	headCalls int32
}

type shiftedMtimeObject struct {
	object.Object
	mtime time.Time
}

func (o *shiftedMtimeObject) Mtime() time.Time { return o.mtime }

func (s *staleListingStore) List(ctx context.Context, prefix, marker, token, delimiter string, limit int64, followLink bool) ([]object.Object, bool, string, error) {
	objs, hasMore, nextToken, err := s.ObjectStorage.List(ctx, prefix, marker, token, delimiter, limit, followLink)
	if err != nil {
		return nil, false, "", err
	}
	shifted := make([]object.Object, 0, len(objs))
	for _, o := range objs {
		shifted = append(shifted, &shiftedMtimeObject{Object: o, mtime: o.Mtime().Add(s.listDelta)})
	}
	return shifted, hasMore, nextToken, nil
}

func (s *staleListingStore) Head(ctx context.Context, key string) (object.Object, error) {
	atomic.AddInt32(&s.headCalls, 1)
	return s.ObjectStorage.Head(ctx, key)
}

// TestSecondGateUsesLiveDestinationHead 验证第二层门卫拿到的是目标端实时 Head，
// 而不是 listing 快照：listing 里目标 mtime 更旧，但真实目标比源端新，必须跳过保护。
func TestSecondGateUsesLiveDestinationHead(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("new-src"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	time.Sleep(2 * time.Millisecond)
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("app-dst"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}

	staleDst := &staleListingStore{ObjectStorage: dst, listDelta: -3 * time.Hour}
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = nil

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64}
	if err := Sync(src, staleDst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	if got := atomic.LoadInt32(&staleDst.headCalls); got == 0 {
		t.Fatal("second gate did not Head the destination")
	}
	if got := readAll(t, dst, "a.txt"); got != "app-dst" {
		t.Fatalf("destination newer data was overwritten: got %q, want %q", got, "app-dst")
	}
	rec := gateMock.getRecord("a.txt")
	if rec == nil || rec.Status != "skipped" {
		t.Fatalf("gate record = %+v, want status=skipped", rec)
	}
}

// headErrorStore 让目标端 Head 始终返回不可重试错误（EPERM），并统计调用次数。
type headErrorStore struct {
	object.ObjectStorage
	headCalls int32
}

func (s *headErrorStore) Head(ctx context.Context, key string) (object.Object, error) {
	atomic.AddInt32(&s.headCalls, 1)
	return nil, syscall.EPERM
}

// TestSecondGateHeadErrorDoesNotOverwrite 验证 Head 失败按 failed 处理：
// 不能把 Head 失败当成“目标端不存在”，否则会绕过第二层保护覆盖目标端。
func TestSecondGateHeadErrorDoesNotOverwrite(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("new-src"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	time.Sleep(2 * time.Millisecond)
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("app-dst"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}

	headFailDst := &headErrorStore{ObjectStorage: dst}
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = nil

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64}
	err := Sync(src, headFailDst, cfg)
	if err == nil {
		t.Fatal("second gate Head failure should make Sync return an error")
	}
	if !strings.Contains(err.Error(), "failed to handle 1 objects") {
		t.Fatalf("unexpected Sync error: %v", err)
	}
	if got := atomic.LoadInt32(&headFailDst.headCalls); got == 0 {
		t.Fatal("second gate did not call destination Head")
	}
	if got := readAll(t, dst, "a.txt"); got != "app-dst" {
		t.Fatalf("destination was overwritten after Head failure: got %q, want %q", got, "app-dst")
	}
	rec := gateMock.getRecord("a.txt")
	if rec == nil || rec.Status != "failed" {
		t.Fatalf("gate record = %+v, want status=failed", rec)
	}
}
