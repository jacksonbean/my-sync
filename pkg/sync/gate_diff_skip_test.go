package sync

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// TestSecondGateDiffSkipIsCounted 覆盖 produce 里第二层门卫的接线——
// gate_test.go 的 TestRecordSkipDiff 只测 diff 怎么算，测不到"跳过时到底有没有计数"。
//
// 场景：目标端 a.txt 存在、mtime 不早于源端（第二层门卫跳过），且大小与源不同（内容已分叉）。
// 预期：
//   - 目标端对象不被覆盖（跳过是设计意图）
//   - gateDiffSkipCount = 1，收尾样本里有 a.txt 和两侧 size
//   - gate 表里记 status=skipped 且 diff=true
func TestSecondGateDiffSkipIsCounted(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")

	if err := src.Put(ctx, "a.txt", bytes.NewReader(bytes.Repeat([]byte("x"), 100))); err != nil {
		t.Fatalf("put src a.txt: %s", err)
	}
	// 目标端同名对象内容不同（200 字节），且后写入 → mtime 不早于源端
	if err := dst.Put(ctx, "a.txt", bytes.NewReader(bytes.Repeat([]byte("y"), 200))); err != nil {
		t.Fatalf("put dst a.txt: %s", err)
	}

	// gate 表里没有记录 → 第一层放行，落到第二层门卫
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	dbMock := &mockDbServiceForSync{}

	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = sync_db.NewAsyncDbService(dbMock)
	syncDbJobID = "test-gate-diff-job"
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
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("sync: %s", err)
	}

	if n := atomic.LoadInt64(&gateDiffSkipCount); n != 1 {
		t.Errorf("gateDiffSkipCount = %d, want 1", n)
	}

	gateDiffSkipMu.Lock()
	samples := append([]string(nil), gateDiffSkipSamples...)
	gateDiffSkipMu.Unlock()
	if len(samples) != 1 {
		t.Fatalf("收尾样本数 = %d, want 1（样本: %v）", len(samples), samples)
	}
	if !strings.Contains(samples[0], "a.txt") ||
		!strings.Contains(samples[0], "100") ||
		!strings.Contains(samples[0], "200") {
		t.Errorf("样本应包含 key 与两侧 size，实际: %q", samples[0])
	}

	// 跳过是设计意图：目标端对象不能被覆盖
	dObj, err := dst.Head(ctx, "a.txt")
	if err != nil {
		t.Fatalf("head dst a.txt: %s", err)
	}
	if dObj.Size() != 200 {
		t.Errorf("目标端对象被覆盖了: size=%d, want 200", dObj.Size())
	}

	rec := gateMock.getRecord("a.txt")
	if rec == nil {
		t.Fatalf("gate 表里没有 a.txt 的记录")
	}
	if rec.Status != "skipped" || !rec.Diff {
		t.Errorf("gate 记录应为 status=skipped 且 diff=true，实际 status=%q diff=%v", rec.Status, rec.Diff)
	}
}

// TestSecondGateSkipWithoutSizeDiffIsNotCounted 验证"目标端只是 mtime 更新、大小没变"
// 不会被误报成分叉——否则告警会被大量正常跳过刷屏。
func TestSecondGateSkipWithoutSizeDiffIsNotCounted(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")

	if err := src.Put(ctx, "a.txt", bytes.NewReader(bytes.Repeat([]byte("x"), 100))); err != nil {
		t.Fatalf("put src a.txt: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader(bytes.Repeat([]byte("x"), 100))); err != nil {
		t.Fatalf("put dst a.txt: %s", err)
	}

	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	dbMock := &mockDbServiceForSync{}

	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = sync_db.NewAsyncDbService(dbMock)
	syncDbJobID = "test-gate-nodiff-job"
	set, _ := parseDbRecordStatus([]string{"copied", "failed"}, false)
	dbRecordStatusSet = set

	srcDelayDelMu.Lock()
	srcDelayDel = nil
	srcDelayDelMu.Unlock()
	dstDelayDelMu.Lock()
	dstDelayDel = nil
	dstDelayDelMu.Unlock()

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("sync: %s", err)
	}

	if n := atomic.LoadInt64(&gateDiffSkipCount); n != 0 {
		t.Errorf("大小一致时不应计入分叉，gateDiffSkipCount = %d, want 0", n)
	}
	gateDiffSkipMu.Lock()
	got := len(gateDiffSkipSamples)
	gateDiffSkipMu.Unlock()
	if got != 0 {
		t.Errorf("大小一致时不应留样本，实际 %d 条", got)
	}
}

// TestRecordGateDiffSkipSampleCap 验证计数不受样本上限影响，且样本不会把日志刷爆。
func TestRecordGateDiffSkipSampleCap(t *testing.T) {
	atomic.StoreInt64(&gateDiffSkipCount, 0)
	gateDiffSkipMu.Lock()
	gateDiffSkipSamples = nil
	gateDiffSkipMu.Unlock()

	total := gateDiffSampleLimit * 3
	for i := 0; i < total; i++ {
		recordGateDiffSkip(fmt.Sprintf("k%d", i), 1, 2)
	}

	if n := atomic.LoadInt64(&gateDiffSkipCount); n != int64(total) {
		t.Errorf("gateDiffSkipCount = %d, want %d（计数不能被样本上限截断）", n, total)
	}
	gateDiffSkipMu.Lock()
	got := len(gateDiffSkipSamples)
	gateDiffSkipMu.Unlock()
	if got != gateDiffSampleLimit {
		t.Errorf("样本数 = %d, want %d（应封顶）", got, gateDiffSampleLimit)
	}
}
