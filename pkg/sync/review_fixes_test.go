package sync

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// 本文件覆盖 2026-12-23 复审修复的回归：checkpoint 续跑重新走 gate/选择策略、
// 第二层 Head 失败持久化、层级 listing 的顶层 prefix 状态、delimiter fallback 的
// --start 语义、--limit 与 extra 删除的原子 claim、跨 Sync 全局状态重置、
// 目标端 listing 缺失 key 的实时 Head、--delete-src-after 失败审计、
// checkpoint Save 与 --limit 的数据竞争、scan CSV 写失败、参数校验。

func reviewConfig(ckptDir string) *Config {
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, Quiet: true,
	}
	if ckptDir != "" {
		cfg.EnableCheckpoint = true
		cfg.CheckpointFile = ckptDir
		cfg.CheckpointInterval = time.Hour
	}
	return cfg
}

// seedPendingCheckpoint 写一个「root prefix 已列完、只剩一个 pending 对象」的 checkpoint。
func seedPendingCheckpoint(t *testing.T, src, dst object.ObjectStorage, cfg *Config, key string) {
	t.Helper()
	obj, err := src.Head(ctx, key)
	if err != nil {
		t.Fatalf("head %s: %v", key, err)
	}
	mgr := NewCheckpointManager(src, dst, cfg)
	mgr.checkpoint.PrefixState[""] = &PrefixState{
		ListDone:      true,
		LastListedKey: key,
		PendingKeys:   map[string]object.Object{key: obj},
		FailedKeys:    map[string]object.Object{},
	}
	if err := mgr.Save(mgr.checkpoint); err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}
}

func newGateForTest() *mockDbGateService {
	gate := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	gateSvc = gate
	gateBuf = NewGateRecordBuffer(gate, 500, time.Second)
	syncDbService = nil
	dbRecordStatusSet = nil
	return gate
}

// TestRestorePendingRerunsSecondGate 验证续跑恢复的 pending 对象会重新走第二层门卫：
// 目标端在中断期间被应用改写（mtime 更新）时必须跳过，不能拿旧 listing 快照覆盖。
func TestRestorePendingRerunsSecondGate(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("SOURCE!!"))); err != nil {
		t.Fatalf("put src: %v", err)
	}
	cfg := reviewConfig(t.TempDir())
	seedPendingCheckpoint(t, src, dst, cfg, "a.txt")

	// 中断之后应用写了更新的目标端对象。
	time.Sleep(5 * time.Millisecond)
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("APP-NEW!"))); err != nil {
		t.Fatalf("put dst: %v", err)
	}
	gate := newGateForTest()

	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := readAll(t, dst, "a.txt"); got != "APP-NEW!" {
		t.Fatalf("restored pending overwrote newer destination: %q", got)
	}
	if rec := gate.getRecord("a.txt"); rec == nil || rec.Status != "skipped" {
		t.Fatalf("gate record = %+v, want status=skipped", rec)
	}
}

// TestRestorePendingHonorsIgnoreExisting 验证续跑恢复的 pending 对象同样遵守 --ignore-existing。
func TestRestorePendingHonorsIgnoreExisting(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("SOURCE!!"))); err != nil {
		t.Fatalf("put src: %v", err)
	}
	cfg := reviewConfig(t.TempDir())
	cfg.IgnoreExisting = true
	seedPendingCheckpoint(t, src, dst, cfg, "a.txt")

	// 目标端更旧（按 mtime 本应复制），但 --ignore-existing 必须跳过。
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("OLD-DST!"))); err != nil {
		t.Fatalf("put dst: %v", err)
	}

	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := readAll(t, dst, "a.txt"); got != "OLD-DST!" {
		t.Fatalf("--ignore-existing must skip restored pending object: %q", got)
	}
}

// TestRestorePendingClearsMissingSource 验证源端对象已消失时，恢复的 pending key 被清除且不报错。
func TestRestorePendingClearsMissingSource(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatalf("put src: %v", err)
	}
	cfg := reviewConfig(t.TempDir())
	seedPendingCheckpoint(t, src, dst, cfg, "a.txt")
	if err := src.Delete(ctx, "a.txt"); err != nil {
		t.Fatalf("delete src: %v", err)
	}

	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync must not fail when a restored pending source object is gone: %v", err)
	}
	if _, err := dst.Head(ctx, "a.txt"); err == nil {
		t.Fatal("deleted source object must not be copied")
	}
}

// reviewFlakyHeadStore 让目标端 Head 在 fail==1 时返回不可重试错误。
type reviewFlakyHeadStore struct {
	object.ObjectStorage
	fail int32
}

func (s *reviewFlakyHeadStore) Head(ctx context.Context, key string) (object.Object, error) {
	if atomic.LoadInt32(&s.fail) == 1 {
		return nil, syscall.EPERM
	}
	return s.ObjectStorage.Head(ctx, key)
}

// TestSecondGateHeadFailurePersistedInCheckpoint 验证第二层 Head 失败的对象会进 checkpoint，
// 续跑一定重试（修复前只推进 LastListedKey，续跑 failed:0 却没处理它）。
func TestSecondGateHeadFailurePersistedInCheckpoint(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	rawDst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := rawDst.Put(ctx, "bad", bytes.NewReader([]byte("old-bad"))); err != nil {
		t.Fatalf("put dst: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if err := src.Put(ctx, "bad", bytes.NewReader([]byte("new-bad"))); err != nil {
		t.Fatalf("put src: %v", err)
	}
	dst := &reviewFlakyHeadStore{ObjectStorage: rawDst}
	atomic.StoreInt32(&dst.fail, 1)

	cfg := reviewConfig(t.TempDir())
	newGateForTest()
	if err := Sync(src, dst, cfg); err == nil {
		t.Fatal("run 1 must fail when the second gate Head fails")
	}

	// 续跑：Head 恢复正常。Sync 的收尾 defer 会清掉 gateSvc/gateBuf，
	// 真实运行由 --db 重新初始化，这里同样重新注入。
	atomic.StoreInt32(&dst.fail, 0)
	newGateForTest()
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := readAll(t, rawDst, "bad"); got != "new-bad" {
		t.Fatalf("resumed run did not retry the head-failed key: %q", got)
	}
}

// listErrorStore 让 delimiter listing 始终失败（非 ErrNotSUP）。
type listErrorStore struct {
	object.ObjectStorage
}

func (s *listErrorStore) List(ctx context.Context, prefix, marker, token, delimiter string, limit int64, followLink bool) ([]object.Object, bool, string, error) {
	return nil, false, "", errors.New("list boom")
}

// TestStartProducerRegistersRootPrefixState 验证层级 listing 在目标端首次 List 失败时，
// checkpoint 里仍然有 root prefix 状态，续跑可以重新列出根对象（修复前 root state 缺失，
// 续跑会静默跳过未列出的根对象/兄弟前缀）。
func TestStartProducerRegistersRootPrefixState(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "z.txt", bytes.NewReader([]byte("z"))); err != nil {
		t.Fatalf("put src: %v", err)
	}
	cfg := reviewConfig(t.TempDir())
	cfg.ListThreads = 2
	cfg.ListDepth = 2

	mgr := NewCheckpointManager(src, dst, cfg)
	cfg.concurrentList = make(chan int, cfg.ListThreads)
	tasks := make(chan object.Object, 16)
	if err := startProducer(tasks, src, &listErrorStore{ObjectStorage: dst}, "", cfg.ListDepth, cfg, mgr); err == nil {
		t.Fatal("startProducer must fail when the destination delimiter listing fails")
	}
	if _, ok := mgr.checkpoint.PrefixState[""]; !ok {
		t.Fatalf("checkpoint must keep the root prefix state, got prefixes %v", keysOfPrefixState(mgr.checkpoint.PrefixState))
	}
	if err := mgr.Save(mgr.checkpoint); err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}

	// 续跑：目标端恢复正常后必须重新列出 root 并复制 z.txt。
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if _, err := dst.Head(ctx, "z.txt"); err != nil {
		t.Fatalf("resume must re-list the root prefix: %v", err)
	}
}

func keysOfPrefixState(m map[string]*PrefixState) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestFlatStartSurvivesDelimiterFallback 验证 file 后端（List 不支持 → delimiter fallback）
// 不会丢 --start 指定的平铺 key。
func TestFlatStartSurvivesDelimiterFallback(t *testing.T) {
	src, _ := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	dst, _ := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	for _, k := range []string{"a", "b", "c"} {
		if err := src.Put(ctx, k, bytes.NewReader([]byte(k))); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	cfg := reviewConfig("")
	cfg.Start = "b"
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	for _, k := range []string{"b", "c"} {
		if _, err := dst.Head(ctx, k); err != nil {
			t.Fatalf("%s must be synced: %v", k, err)
		}
	}
	if _, err := dst.Head(ctx, "a"); err == nil {
		t.Fatal("a is before --start and must not be synced")
	}
}

// TestFlatStartWithDeleteDstKeepsStartObject 验证 --delete-dst 下 fallback 不会把
// 目标端已有的 --start 对象当 extra 删掉。
func TestFlatStartWithDeleteDstKeepsStartObject(t *testing.T) {
	src, _ := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	dst, _ := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	for _, k := range []string{"a", "b", "c"} {
		if err := src.Put(ctx, k, bytes.NewReader([]byte(k))); err != nil {
			t.Fatalf("put src %s: %v", k, err)
		}
		if err := dst.Put(ctx, k, bytes.NewReader([]byte("dst-"+k))); err != nil {
			t.Fatalf("put dst %s: %v", k, err)
		}
	}
	cfg := reviewConfig("")
	cfg.Start = "b"
	cfg.DeleteDst = true
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if _, err := dst.Head(ctx, "b"); err != nil {
		t.Fatalf("--start object must not be deleted from destination: %v", err)
	}
}

// TestListAllIncludeStartFalseDoesNotRepeatStart 验证 checkpoint 续跑（includeStart=false）
// 在 delimiter fallback 下不会重复送出起点 key。
func TestListAllIncludeStartFalseDoesNotRepeatStart(t *testing.T) {
	src, _ := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	for _, k := range []string{"a", "b", "c"} {
		if err := src.Put(ctx, k, bytes.NewReader([]byte(k))); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	ch, err := listAll(ctx, src, "", "b", "", true, false)
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	var got []string
	for obj := range ch {
		if obj == nil {
			t.Fatal("unexpected nil sentinel")
		}
		got = append(got, obj.Key())
	}
	for _, k := range got {
		if k == "b" || k < "b" {
			t.Fatalf("includeStart=false must not emit keys before/at start: %v", got)
		}
	}
	if len(got) == 0 {
		t.Fatal("expected keys after start")
	}
}

// TestLimitWithDeleteDstExtra 验证 --limit 与 extra 删除共用原子名额：
// extra 删掉后仍要处理一个源对象，且 Limit 不会变成负数。
func TestLimitWithDeleteDstExtra(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	for _, k := range []string{"b", "c"} {
		if err := src.Put(ctx, k, bytes.NewReader([]byte(k))); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	if err := dst.Put(ctx, "a-extra", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatalf("put extra: %v", err)
	}
	cfg := reviewConfig("")
	cfg.Limit = 2
	cfg.DeleteDst = true
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if _, err := dst.Head(ctx, "a-extra"); err == nil {
		t.Fatal("extra destination object should be deleted")
	}
	if _, err := dst.Head(ctx, "b"); err != nil {
		t.Fatalf("source object b must still be processed: %v", err)
	}
	if _, err := dst.Head(ctx, "c"); err == nil {
		t.Fatal("limit=2 must stop after the extra and b")
	}
	if cfg.Limit < 0 {
		t.Fatalf("Limit must never go negative (negative means unlimited): %d", cfg.Limit)
	}
}

// TestClaimLimitNeverGoesNegative 验证并发 claim 不会把 Limit 扣成负数。
func TestClaimLimitNeverGoesNegative(t *testing.T) {
	cfg := &Config{Limit: 5}
	var wg sync.WaitGroup
	var granted int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if claimLimit(cfg) {
				atomic.AddInt64(&granted, 1)
			}
		}()
	}
	wg.Wait()
	if got := atomic.LoadInt64(&granted); got != 5 {
		t.Fatalf("granted %d slots, want 5", got)
	}
	if cfg.Limit != 0 {
		t.Fatalf("Limit = %d, want 0", cfg.Limit)
	}
}

// TestSyncResetsDelayedDeletes 验证上一次 Sync 遗留的延迟删除列表不会影响下一次 Sync。
func TestSyncResetsDelayedDeletes(t *testing.T) {
	src1, _ := object.CreateStorage("mem", "", "", "", "")
	dst1, _ := object.CreateStorage("mem", "", "", "", "")
	if err := dst1.Put(ctx, "old/", bytes.NewReader([]byte(""))); err != nil {
		t.Fatalf("put dir: %v", err)
	}
	cfg1 := reviewConfig("")
	cfg1.Dirs = true
	cfg1.DeleteDst = true
	if err := Sync(src1, dst1, cfg1); err != nil {
		t.Fatalf("run 1: %v", err)
	}

	src2, _ := object.CreateStorage("mem", "", "", "", "")
	dst2, _ := object.CreateStorage("mem", "", "", "", "")
	if err := dst2.Put(ctx, "old/", bytes.NewReader([]byte(""))); err != nil {
		t.Fatalf("put dir: %v", err)
	}
	cfg2 := reviewConfig("")
	if err := Sync(src2, dst2, cfg2); err != nil {
		t.Fatalf("run 2: %v", err)
	}
	if _, err := dst2.Head(ctx, "old/"); err != nil {
		t.Fatalf("second run must not apply stale delayed deletes: %v", err)
	}
}

// hiddenFromListStore 让某个 key 不出现在 List 结果里，但 Head 仍能返回它，
// 模拟「目标端在 listing 期间被应用写入」。
type hiddenFromListStore struct {
	object.ObjectStorage
	hidden string
}

func (s *hiddenFromListStore) List(ctx context.Context, prefix, marker, token, delimiter string, limit int64, followLink bool) ([]object.Object, bool, string, error) {
	objs, hasMore, next, err := s.ObjectStorage.List(ctx, prefix, marker, token, delimiter, limit, followLink)
	if err != nil {
		return nil, false, "", err
	}
	kept := make([]object.Object, 0, len(objs))
	for _, o := range objs {
		if o.Key() == s.hidden {
			continue
		}
		kept = append(kept, o)
	}
	return kept, hasMore, next, nil
}

// TestLiveHeadForKeyMissingFromDstListing 验证门卫模式下，即使目标端 listing 快照里
// 没有这个 key，也会实时 Head 一次，保护 listing 期间被应用写入的目标端新数据。
func TestLiveHeadForKeyMissingFromDstListing(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	rawDst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("SOURCE!!"))); err != nil {
		t.Fatalf("put src: %v", err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := rawDst.Put(ctx, "a.txt", bytes.NewReader([]byte("APP-NEW!"))); err != nil {
		t.Fatalf("put dst: %v", err)
	}
	dst := &hiddenFromListStore{ObjectStorage: rawDst, hidden: "a.txt"}
	gate := newGateForTest()

	cfg := reviewConfig("")
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := readAll(t, rawDst, "a.txt"); got != "APP-NEW!" {
		t.Fatalf("destination written after listing was overwritten: %q", got)
	}
	if rec := gate.getRecord("a.txt"); rec == nil || rec.Status != "skipped" {
		t.Fatalf("gate record = %+v, want status=skipped", rec)
	}
}

// deleteFailStore 让源端 Delete 始终失败。
type deleteFailStore struct {
	object.ObjectStorage
}

func (s *deleteFailStore) Delete(ctx context.Context, key string, getters ...object.AttrGetter) error {
	return syscall.EPERM
}

// TestDeleteSrcAfterFailureAuditedAsFailed 验证 --delete-src-after 删除源失败时
// 明细写 failed、gate 写 failed（修复前写 copied/success，job failed 与审计不一致）。
func TestDeleteSrcAfterFailureAuditedAsFailed(t *testing.T) {
	rawSrc, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := rawSrc.Put(ctx, "a.txt", bytes.NewReader([]byte("data"))); err != nil {
		t.Fatalf("put src: %v", err)
	}
	src := &deleteFailStore{ObjectStorage: rawSrc}

	dbMock := &mockDbServiceForSync{}
	gate := newGateForTest()
	syncDbService = sync_db.NewAsyncDbService(dbMock)
	syncDbJobID = "review-delete-src-after"
	dbRecordStatusSet = nil

	cfg := reviewConfig("")
	cfg.DeleteSrcAfter = true
	if err := Sync(src, dst, cfg); err == nil {
		t.Fatal("Sync must fail when the source delete fails")
	}

	statuses := dbMock.statuses()
	if len(statuses) == 0 {
		t.Fatal("expected audit records")
	}
	for _, st := range statuses {
		if st == sync_db.StatusCopied {
			t.Fatalf("source delete failure must not be audited as copied: %v", statuses)
		}
	}
	foundFailed := false
	for _, st := range statuses {
		if st == sync_db.StatusFailed {
			foundFailed = true
		}
	}
	if !foundFailed {
		t.Fatalf("expected a failed audit row, got %v", statuses)
	}
	if rec := gate.getRecord("a.txt"); rec == nil || rec.Status != "failed" {
		t.Fatalf("gate record = %+v, want status=failed", rec)
	}
}

// TestCheckpointSaveRaceFreeWithLimit 验证 checkpoint 保存与 --limit 的原子修改之间没有数据竞争
// （需要 -race 才会真正报错）。
func TestCheckpointSaveRaceFreeWithLimit(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	cfg := reviewConfig(t.TempDir())
	cfg.Limit = 1000
	mgr := NewCheckpointManager(src, dst, cfg)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			cfg.LimitDecr()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if err := mgr.Save(mgr.checkpoint); err != nil {
				t.Errorf("save: %v", err)
				return
			}
		}
	}()
	wg.Wait()
}

// TestScanCSVWriteErrorFailsRun 验证 scan 模式在 CSV 写失败时返回错误，而不是留下截断文件却 exit 0。
func TestScanCSVWriteErrorFailsRun(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("data"))); err != nil {
		t.Fatalf("put: %v", err)
	}
	f, err := os.CreateTemp(t.TempDir(), "scan*.csv")
	if err != nil {
		t.Fatal(err)
	}
	// 关闭底层文件，让 csv.Writer 的写入失败。
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	outputCSV = csv.NewWriter(f)
	outputCSVFile = f
	syncDbService = nil
	defer func() {
		outputCSV = nil
		outputCSVFile = nil
		csvWriteErr = nil
	}()

	err = scanSingle(src, &Config{MaxSize: math.MaxInt64})
	if err == nil || !strings.Contains(err.Error(), "CSV") {
		t.Fatalf("scan-single must fail on CSV write error, got %v", err)
	}
}

// TestSyncRejectsInvalidConcurrencyAndInterval 验证参数校验不会 panic 或永久阻塞。
func TestSyncRejectsInvalidConcurrencyAndInterval(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")

	cfg := reviewConfig("")
	cfg.ListThreads = -1
	if err := Sync(src, dst, cfg); err == nil {
		t.Fatal("negative --list-threads must be rejected")
	}

	cfg = reviewConfig("")
	cfg.EnableCheckpoint = true
	cfg.CheckpointFile = t.TempDir()
	cfg.CheckpointInterval = 0
	if err := Sync(src, dst, cfg); err == nil {
		t.Fatal("--checkpoint-interval <= 0 must be rejected")
	}
}
