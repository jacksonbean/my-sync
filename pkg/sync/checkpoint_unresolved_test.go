package sync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// failKeyStore 允许测试在第一次运行中让指定 key 的 Put 立即失败，之后再放行。
type failKeyStore struct {
	object.ObjectStorage
	mu      sync.Mutex
	failKey string
	fail    bool
}

func (s *failKeyStore) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) error {
	s.mu.Lock()
	fail := s.fail && key == s.failKey
	s.mu.Unlock()
	if fail {
		return fmt.Errorf("injected put failure for %s: %w", key, syscall.EACCES)
	}
	return s.ObjectStorage.Put(ctx, key, in, getters...)
}

func (s *failKeyStore) setFail(v bool) {
	s.mu.Lock()
	s.fail = v
	s.mu.Unlock()
}

// TestCheckpointResumeKeepsSrcUpdatedAlert 验证 checkpoint 续跑时不会漏掉上一轮
// 的 src_updated：即使 checkpoint 因为另一个 key 失败而保留了 PrefixState，
// 重新运行也必须再次报 src_updated 并继续非零退出。
func TestCheckpointResumeKeepsSrcUpdatedAlert(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil { // 5 B
		t.Fatalf("put src a: %s", err)
	}
	if err := src.Put(ctx, "c.txt", bytes.NewReader([]byte("charlie"))); err != nil { // 7 B
		t.Fatalf("put src c: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("old!"))); err != nil { // 4 B
		t.Fatalf("put dst a: %s", err)
	}
	aObj, _ := src.Head(ctx, "a.txt")
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{
		"a.txt": {Key: "a.txt", SourceMtime: aObj.Mtime(), SourceSize: 4, Status: "success"},
	}}
	failDst := &failKeyStore{ObjectStorage: dst, failKey: "c.txt", fail: true}
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
		EnableCheckpoint: true, CheckpointFile: t.TempDir(), CheckpointInterval: time.Hour,
	}

	run := func() error {
		gateSvc = gateMock
		gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
		syncDbService = nil
		return Sync(src, failDst, cfg)
	}

	// 第一次：a.txt 被保留 mtime 地改写（src_updated），c.txt 复制失败留下 failed
	// checkpoint 状态——这正是续跑时 PrefixState 仍存在的场景。
	err1 := run()
	if err1 == nil {
		t.Fatal("first run should fail")
	}
	if n := atomic.LoadInt64(&gateSrcUpdatedCount); n != 1 {
		t.Fatalf("first run gateSrcUpdatedCount = %d, want 1", n)
	}

	// 第二次：c.txt 放行；checkpoint 会从 LastListedKey 之后继续。a.txt 必须被
	// checkpoint 中的 unresolved 集合显式重判，再次报 src_updated。
	failDst.setFail(false)
	err2 := run()
	if err2 == nil {
		t.Fatal("resumed run must still fail because src_updated is unresolved")
	}
	if n := atomic.LoadInt64(&gateSrcUpdatedCount); n != 1 {
		t.Fatalf("resumed run gateSrcUpdatedCount = %d, want 1 (alert must survive resume)", n)
	}
	// 续跑计数按本轮实际处理对象统计：a.txt 重判 + c.txt 续传 = 2，而不是把
	// 第一轮 restored 的计数再累加一次（曾出现 Found: 4, skipped: 2）。
	if got := handled.GetTotal(); got != 2 {
		t.Errorf("resumed run Found = %d, want 2", got)
	}
	if got := skipped.Current(); got != 1 {
		t.Errorf("resumed run skipped = %d, want 1", got)
	}
	if got := copied.Current(); got != 1 {
		t.Errorf("resumed run copied = %d, want 1", got)
	}
	if !strings.Contains(err2.Error(), "src_updated") && !strings.Contains(err2.Error(), "mtime change") {
		t.Fatalf("resumed run error should mention src_updated, got: %v", err2)
	}
	if got := readAll(t, dst, "a.txt"); got != "old!" {
		t.Fatalf("src_updated destination was overwritten: got %q", got)
	}
	saved := gateMock.getRecord("a.txt")
	if saved == nil || saved.Status != sync_db.GateStatusSrcUpdated {
		t.Fatalf("gate record after resume = %+v, want status=src_updated", saved)
	}
	// checkpoint 中仍保留 unresolved key，下一轮继续会再次重判。
	mgr := NewCheckpointManager(src, dst, cfg)
	ckpt, err := mgr.Load()
	if err != nil {
		t.Fatalf("load checkpoint after resume: %v", err)
	}
	if _, ok := ckpt.UnresolvedKeys["a.txt"]; !ok {
		t.Fatalf("checkpoint unresolved keys = %v, want a.txt", ckpt.UnresolvedKeys)
	}

	// 第三次：无 prefix/failed 状态、只剩 unresolved key 时走 fresh full scan，
	// 仍必须通过 gate 重新发现 src_updated（不能因为“checkpoint 里只有 unresolved”就丢信号）。
	err3 := run()
	if err3 == nil {
		t.Fatal("third run must still fail because src_updated is unresolved")
	}
	if n := atomic.LoadInt64(&gateSrcUpdatedCount); n != 1 {
		t.Fatalf("third run gateSrcUpdatedCount = %d, want 1", n)
	}
}

// TestCheckpointResumeKeepsDstMissingAlert 验证 dst_missing 同样会跨 checkpoint
// 续跑保留：另一个 key 失败导致 prefix 状态留存时，重跑仍能再次报 dst_missing。
func TestCheckpointResumeKeepsDstMissingAlert(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put src a: %s", err)
	}
	if err := src.Put(ctx, "c.txt", bytes.NewReader([]byte("charlie"))); err != nil {
		t.Fatalf("put src c: %s", err)
	}
	// 目标端没有 a.txt（被外部删除）；c.txt 第一次 Put 失败。
	aObj, _ := src.Head(ctx, "a.txt")
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{
		"a.txt": {Key: "a.txt", SourceMtime: aObj.Mtime(), SourceSize: aObj.Size(), Status: "success"},
	}}
	failDst := &failKeyStore{ObjectStorage: dst, failKey: "c.txt", fail: true}
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
		EnableCheckpoint: true, CheckpointFile: t.TempDir(), CheckpointInterval: time.Hour,
	}
	run := func() error {
		gateSvc = gateMock
		gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
		syncDbService = nil
		return Sync(src, failDst, cfg)
	}
	if err := run(); err == nil || atomic.LoadInt64(&dstMissingCount) != 1 {
		t.Fatalf("first run should report dst_missing, err=%v count=%d", err, atomic.LoadInt64(&dstMissingCount))
	}
	failDst.setFail(false)
	err := run()
	if err == nil {
		t.Fatal("resumed run must still fail because dst_missing is unresolved")
	}
	if n := atomic.LoadInt64(&dstMissingCount); n != 1 {
		t.Fatalf("resumed run dstMissingCount = %d, want 1", n)
	}
	if !strings.Contains(err.Error(), "no longer exist") {
		t.Fatalf("resumed run error should mention dst_missing, got: %v", err)
	}
	if _, e := dst.Head(ctx, "a.txt"); e == nil {
		t.Fatal("dst_missing key must not be auto-copied back")
	}
}
