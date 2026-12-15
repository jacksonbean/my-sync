package sync

import (
	"bytes"
	"io"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// readAll 读出对象全文，供断言"目标端没有被覆盖"用。
func readAll(t *testing.T, s object.ObjectStorage, key string) string {
	t.Helper()
	r, err := s.Get(ctx, key, 0, -1)
	if err != nil {
		t.Fatalf("get %s: %s", key, err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read %s: %s", key, err)
	}
	return string(b)
}

// TestGateSrcUpdatedIsRecordedNotCopied 覆盖第一层门卫"源端 mtime 未变但 size 变了"
// 这条路径的集成接线——gate_test.go 只测门卫函数本身，测不到"命中后是否真的没复制、
// 是否落库、是否让退出码非 0"。
//
// 场景：gate 表说 a.txt / b.txt 上次都同步成功。
//   - a.txt：源端 mtime 与记录一致，但 size 从 4 变成了 5（源端被保留 mtime 的方式覆盖）
//   - b.txt：mtime 与 size 都和记录一致（正常跳过）
//
// 预期：
//   - a.txt **不**被复制到目标端（目标端可能已被应用改写，自动覆盖会毁数据）
//   - a.txt 以 StatusSrcUpdated 落明细表，且绕过 --db-record-status 白名单
//   - gate 表里 a.txt 的 status 变成 src_updated，但 source_mtime/source_size
//     **保持上次成功同步的值**——否则下一轮会看到"mtime 未变 + size 也未变"直接
//     GateSkip，这批 key 就被静默遗忘了
//   - gateSrcUpdatedCount = 1，gateFastSkipCount = 1
//   - Sync() 返回非 nil 错误（退出码非 0）
func TestGateSrcUpdatedIsRecordedNotCopied(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")

	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil { // 5 B
		t.Fatalf("put src a.txt: %s", err)
	}
	if err := src.Put(ctx, "b.txt", bytes.NewReader([]byte("bravo"))); err != nil { // 5 B
		t.Fatalf("put src b.txt: %s", err)
	}
	// 目标端 a.txt 是**旧内容**（4 B），且故意与源端不同——用来验证不会被覆盖
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("old!"))); err != nil {
		t.Fatalf("put dst a.txt: %s", err)
	}
	if err := dst.Put(ctx, "b.txt", bytes.NewReader([]byte("bravo"))); err != nil {
		t.Fatalf("put dst b.txt: %s", err)
	}

	aObj, err := src.Head(ctx, "a.txt")
	if err != nil {
		t.Fatalf("head src a.txt: %s", err)
	}
	bObj, err := src.Head(ctx, "b.txt")
	if err != nil {
		t.Fatalf("head src b.txt: %s", err)
	}
	if aObj.Size() == 4 {
		t.Fatalf("测试前提不成立：源端 a.txt 应为 5 B，实际 %d B", aObj.Size())
	}

	// a.txt 的记录：mtime 与源端**一致**，但 size 是旧的 4 B → 触发 src_updated。
	// b.txt 的记录：mtime 与 size 都一致 → 正常快速跳过。
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{
		"a.txt": {Key: "a.txt", SourceMtime: aObj.Mtime(), SourceSize: 4, Status: "success"},
		"b.txt": {Key: "b.txt", SourceMtime: bObj.Mtime(), SourceSize: bObj.Size(), Status: "success"},
	}}
	dbMock := &mockDbServiceForSync{}

	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = sync_db.NewAsyncDbService(dbMock)
	syncDbJobID = "test-src-updated-job"
	// 模拟 CLI 默认白名单：只有 copied/failed。src_updated 必须绕过去。
	set, err := parseDbRecordStatus([]string{"copied", "failed"}, false)
	if err != nil {
		t.Fatalf("parse status: %s", err)
	}
	dbRecordStatusSet = set

	srcDelayDelMu.Lock()
	srcDelayDel = nil
	srcDelayDelMu.Unlock()
	dstDelayDelMu.Lock()
	dstDelayDel = nil
	dstDelayDelMu.Unlock()

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64}

	syncErr := Sync(src, dst, cfg)
	if syncErr == nil {
		t.Fatalf("src_updated 应让 Sync() 返回非 nil 错误（退出码非 0），实际 nil")
	}
	if !strings.Contains(syncErr.Error(), "without an mtime change") {
		t.Errorf("错误信息应说明源端在 mtime 未变的情况下改了内容，实际: %v", syncErr)
	}
	if !strings.Contains(syncErr.Error(), "--files-from") {
		t.Errorf("错误信息应提示可用 --files-from + --force-update 补同步，实际: %v", syncErr)
	}

	// 1. 目标端 a.txt 必须保持旧内容——绝不能被自动覆盖
	if got := readAll(t, dst, "a.txt"); got != "old!" {
		t.Errorf("目标端 a.txt 被覆盖了：got %q, want %q（目标端可能已被应用改写，自动覆盖会毁数据）", got, "old!")
	}

	// 2. 计数：a.txt 是 src_updated，b.txt 是快速跳过
	if n := atomic.LoadInt64(&gateSrcUpdatedCount); n != 1 {
		t.Errorf("gateSrcUpdatedCount = %d, want 1", n)
	}
	if n := atomic.LoadInt64(&gateFastSkipCount); n != 1 {
		t.Errorf("gateFastSkipCount = %d, want 1（b.txt 应走快速路径）", n)
	}
	if n := atomic.LoadInt64(&dstMissingCount); n != 0 {
		t.Errorf("dstMissingCount = %d, want 0（目标端 a.txt 存在，不是 dst_missing）", n)
	}

	// 3. 明细表里必须有且只有一条 src_updated，key 是 a.txt
	var srcUpdated []sync_db.ObjectRecord
	for _, r := range dbMock.records {
		if r.Status == sync_db.StatusSrcUpdated {
			srcUpdated = append(srcUpdated, r)
		}
	}
	if len(srcUpdated) != 1 {
		t.Fatalf("期望 1 条 src_updated 记录，实际 %d 条（全部记录: %v）", len(srcUpdated), dbMock.statuses())
	}
	if srcUpdated[0].SourceKey != "a.txt" {
		t.Errorf("src_updated 记录的 key = %q, want a.txt", srcUpdated[0].SourceKey)
	}
	if !strings.Contains(srcUpdated[0].ErrorMsg, "4 -> 5") {
		t.Errorf("src_updated 记录应说明大小变化 4 -> 5，实际 error_msg: %q", srcUpdated[0].ErrorMsg)
	}

	// 4. b.txt 不应产生 src_updated
	for _, r := range dbMock.records {
		if r.SourceKey == "b.txt" && r.Status == sync_db.StatusSrcUpdated {
			t.Errorf("b.txt 的 mtime 与 size 都未变，不应被记为 src_updated")
		}
	}

	// 5. gate 表记录：status=src_updated，且 source_mtime/source_size 保持上次成功同步的值。
	//    若这里被改写成当前源端状态，下一轮 firstGate 会判 GateSkip，这批 key 就被静默遗忘。
	saved := gateMock.getRecord("a.txt")
	if saved == nil {
		t.Fatalf("gate 表里没有 a.txt 的记录")
	}
	if saved.Status != sync_db.GateStatusSrcUpdated {
		t.Errorf("gate 记录 status = %q, want %q", saved.Status, sync_db.GateStatusSrcUpdated)
	}
	if saved.SourceSize != 4 {
		t.Errorf("gate 记录 source_size = %d, want 4（必须保持上次成功同步的值，否则告警下一轮就消失）", saved.SourceSize)
	}
	if !saved.SourceMtime.Equal(aObj.Mtime().Truncate(time.Second)) &&
		!saved.SourceMtime.Truncate(time.Second).Equal(aObj.Mtime().Truncate(time.Second)) {
		t.Errorf("gate 记录 source_mtime = %s, want %s（必须保持上次成功同步的值）",
			saved.SourceMtime, aObj.Mtime())
	}
	if !saved.Diff {
		t.Errorf("gate 记录 diff 应为 true（源端大小已与上次同步时不同）")
	}
	if !strings.Contains(saved.ErrorMsg, "4 -> 5") {
		t.Errorf("gate 记录 error_msg 应记录新观测到的源端大小，实际: %q", saved.ErrorMsg)
	}

	// 6. 关键回归：这条记录喂回 firstGate 必须**仍然**判 src_updated，
	//    而不是因为 status != success 被无脑放行第二层（那样快速路径永久失效，
	//    且第二层会把状态改写成 skipped，src_updated 语义丢失）。
	obj := &mockObject{key: "a.txt", size: aObj.Size(), mtime: aObj.Mtime()}
	if r := firstGate(obj, saved, false); r != sync_db.GateSrcUpdated {
		t.Errorf("第二轮 firstGate = %v, want GateSrcUpdated（信号必须持续到问题被解决）", r)
	}
}

// TestRecordSrcUpdatedKeepsLastSyncedState 单测 RecordSrcUpdated 的字段语义：
// 保持上次成功同步的 mtime/size，新观测到的大小只写进 error_msg。
func TestRecordSrcUpdatedKeepsLastSyncedState(t *testing.T) {
	mtime := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	rec := &sync_db.SyncRecordV2{
		Key: "a.txt", SourceMtime: mtime, SourceSize: 100, Status: "success",
	}
	obj := &mockObject{key: "a.txt", size: 200, mtime: mtime}

	mock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	buf := NewGateRecordBuffer(mock, 500, time.Second)
	RecordSrcUpdated(buf, obj, rec)
	if err := buf.Close(); err != nil {
		t.Fatalf("close buffer: %s", err)
	}

	saved := mock.getRecord("a.txt")
	if saved == nil {
		t.Fatalf("没有写入记录")
	}
	if saved.SourceSize != 100 {
		t.Errorf("SourceSize = %d, want 100（必须保持上次成功同步的值）", saved.SourceSize)
	}
	if !saved.SourceMtime.Equal(mtime) {
		t.Errorf("SourceMtime = %s, want %s", saved.SourceMtime, mtime)
	}
	if saved.Status != sync_db.GateStatusSrcUpdated {
		t.Errorf("Status = %q, want %q", saved.Status, sync_db.GateStatusSrcUpdated)
	}
	if !strings.Contains(saved.ErrorMsg, "100 -> 200") {
		t.Errorf("ErrorMsg 应记录 100 -> 200，实际: %q", saved.ErrorMsg)
	}
	if !strings.Contains(saved.ErrorMsg, "NOT overwritten") {
		t.Errorf("ErrorMsg 应说明目标端未被覆盖，实际: %q", saved.ErrorMsg)
	}
}

// TestRecordSrcUpdatedNilSafe 验证 nil buffer / nil record 不 panic——
// 第一层分支里 gobj.rec 理论上不会为 nil（firstGate 返回 SrcUpdated 前提就是有记录），
// 但写入路径不该因此崩掉整轮同步。
func TestRecordSrcUpdatedNilSafe(t *testing.T) {
	obj := &mockObject{key: "a.txt", size: 1, mtime: time.Now()}
	rec := &sync_db.SyncRecordV2{Key: "a.txt", Status: "success"}

	RecordSrcUpdated(nil, obj, rec) // nil buffer
	RecordSrcUpdated(nil, obj, nil) // nil buffer + nil record

	mock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	buf := NewGateRecordBuffer(mock, 500, time.Second)
	RecordSrcUpdated(buf, obj, nil) // nil record
	if err := buf.Close(); err != nil {
		t.Fatalf("close buffer: %s", err)
	}
	if mock.getRecord("a.txt") != nil {
		t.Errorf("nil record 不应写入任何记录")
	}
}

// TestGateSrcUpdatedPersistsWhenSizeReverted 验证已标记 src_updated 的对象，即使
// 源端 size 又回到了记录里的旧 baseline，也必须继续告警/非零退出，不能静默 GateSkip。
func TestGateSrcUpdatedPersistsWhenSizeReverted(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil { // 5 B
		t.Fatalf("put src: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("bravo"))); err != nil { // 5 B
		t.Fatalf("put dst: %s", err)
	}
	aObj, _ := src.Head(ctx, "a.txt")
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{
		"a.txt": {Key: "a.txt", SourceMtime: aObj.Mtime(), SourceSize: 5, Status: sync_db.GateStatusSrcUpdated},
	}}
	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = nil
	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64}
	err := Sync(src, dst, cfg)
	if err == nil {
		t.Fatal("src_updated must keep returning non-nil error even after size returns to baseline")
	}
	if n := atomic.LoadInt64(&gateSrcUpdatedCount); n != 1 {
		t.Errorf("gateSrcUpdatedCount = %d, want 1", n)
	}
	if n := atomic.LoadInt64(&gateFastSkipCount); n != 0 {
		t.Errorf("gateFastSkipCount = %d, want 0 (must not silently fast-skip a src_updated row)", n)
	}
	if got := readAll(t, dst, "a.txt"); got != "bravo" {
		t.Errorf("destination for unresolved src_updated was overwritten: got %q", got)
	}
	saved := gateMock.getRecord("a.txt")
	if saved == nil || saved.Status != sync_db.GateStatusSrcUpdated {
		t.Fatalf("gate record = %+v, want status=%s", saved, sync_db.GateStatusSrcUpdated)
	}
	if !strings.Contains(saved.ErrorMsg, "baseline") {
		t.Errorf("error_msg should explain the baseline-size unresolved state, got %q", saved.ErrorMsg)
	}
}

// TestGateSrcUpdatedSamplesAreCapped 验证样本有上限：海量命中时不能把日志刷爆，
// 完整清单在 gate 表里。
func TestGateSrcUpdatedSamplesAreCapped(t *testing.T) {
	atomic.StoreInt64(&gateSrcUpdatedCount, 0)
	gateSrcUpdatedMu.Lock()
	gateSrcUpdatedSamples = nil
	gateSrcUpdatedMu.Unlock()

	for i := 0; i < gateDiffSampleLimit+50; i++ {
		recordGateSrcUpdated("k", 1, 2)
	}

	if n := atomic.LoadInt64(&gateSrcUpdatedCount); n != int64(gateDiffSampleLimit+50) {
		t.Errorf("gateSrcUpdatedCount = %d, want %d（计数不能被样本上限截断）", n, gateDiffSampleLimit+50)
	}
	gateSrcUpdatedMu.Lock()
	got := len(gateSrcUpdatedSamples)
	gateSrcUpdatedMu.Unlock()
	if got != gateDiffSampleLimit {
		t.Errorf("样本数 = %d, want %d（必须封顶，避免刷爆日志）", got, gateDiffSampleLimit)
	}
}
