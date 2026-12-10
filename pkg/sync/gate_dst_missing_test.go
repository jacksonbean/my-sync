package sync

import (
	"bytes"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// TestGateSkipRecordsDstMissing 覆盖 produce 里第一层门卫的集成接线——
// gate_test.go 其余用例只测门卫函数本身，测不到"跳过时是否校验目标端存在"。
//
// 场景：gate 表说 a.txt / b.txt 上次都同步成功；目标端 b.txt 还在、a.txt 已被外部删除。
// 预期：
//   - a.txt 不被复制回来（目标端的删除可能是业务主动的，复制回来等于复活数据）
//   - a.txt 以 StatusDstMissing 落明细表，且绕过 --db-record-status 白名单
//   - b.txt 正常跳过（gate 记录有效），不产生 dst_missing
//   - dstMissingCount 统计为 1
//   - Sync() 返回非 nil 错误（退出码非 0）：对象没被补复制，迁移并未真正完成，
//     nohup/cron 按退出码判断的流水线必须能感知到；job 同步标记为 failed
func TestGateSkipRecordsDstMissing(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")

	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put src a.txt: %s", err)
	}
	if err := src.Put(ctx, "b.txt", bytes.NewReader([]byte("bravo"))); err != nil {
		t.Fatalf("put src b.txt: %s", err)
	}
	// 目标端只留 b.txt —— a.txt 相当于被外部删除了
	if err := dst.Put(ctx, "b.txt", bytes.NewReader([]byte("bravo"))); err != nil {
		t.Fatalf("put dst b.txt: %s", err)
	}

	// gate 记录用源端真实 mtime，保证 firstGate 判定"源 mtime 未变"
	aObj, err := src.Head(ctx, "a.txt")
	if err != nil {
		t.Fatalf("head src a.txt: %s", err)
	}
	bObj, err := src.Head(ctx, "b.txt")
	if err != nil {
		t.Fatalf("head src b.txt: %s", err)
	}
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{
		"a.txt": {Key: "a.txt", SourceMtime: aObj.Mtime(), SourceSize: aObj.Size(), Status: "success"},
		"b.txt": {Key: "b.txt", SourceMtime: bObj.Mtime(), SourceSize: bObj.Size(), Status: "success"},
	}}

	dbMock := &mockDbServiceForSync{}

	// 预置全局状态：Sync() 只在 config.DbDSN != "" 时初始化 gate/db，
	// 这里 DbDSN 留空，改由测试直接注入。
	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = sync_db.NewAsyncDbService(dbMock)
	syncDbJobID = "test-dst-missing-job"
	// 模拟 CLI 默认白名单：只有 copied/failed。dst_missing 必须绕过去。
	set, err := parseDbRecordStatus([]string{"copied", "failed"}, false)
	if err != nil {
		t.Fatalf("parse status: %s", err)
	}
	dbRecordStatusSet = set

	// 清掉其它测试可能残留的延迟删除队列
	srcDelayDelMu.Lock()
	srcDelayDel = nil
	srcDelayDelMu.Unlock()
	dstDelayDelMu.Lock()
	dstDelayDel = nil
	dstDelayDelMu.Unlock()

	cfg := &Config{
		Threads:     1,
		ListThreads: 1,
		Limit:       -1,
		MaxSize:     math.MaxInt64,
	}
	// dst_missing 必须让 Sync() 返回非 nil 错误：目标端被外部删除的对象没有被补复制，
	// 迁移没有真正完成；只打一条收尾告警的话，按退出码判断的自动化完全看不见。
	syncErr := Sync(src, dst, cfg)
	if syncErr == nil {
		t.Fatalf("dst_missing 应让 Sync() 返回非 nil 错误（退出码非 0），实际 nil")
	}
	if !strings.Contains(syncErr.Error(), "no longer exist on the destination") {
		t.Errorf("错误信息应说明目标端对象已不存在且未补复制，实际: %v", syncErr)
	}
	if !strings.Contains(syncErr.Error(), "--force-update") {
		t.Errorf("错误信息应提示可用 --force-update 补回，实际: %v", syncErr)
	}

	// 1. a.txt 不能被自动复制回来
	if _, err := dst.Head(ctx, "a.txt"); err == nil {
		t.Errorf("a.txt 不应被自动补复制（目标端的删除可能是业务主动的），但目标端出现了它")
	}

	// 2. dstMissingCount 应为 1（只有 a.txt；b.txt 是正常跳过）
	if n := atomic.LoadInt64(&dstMissingCount); n != 1 {
		t.Errorf("dstMissingCount = %d, want 1", n)
	}

	// 3. 明细表里必须有且只有一条 dst_missing，key 是 a.txt
	var dstMissing []sync_db.ObjectRecord
	for _, r := range dbMock.records {
		if r.Status == sync_db.StatusDstMissing {
			dstMissing = append(dstMissing, r)
		}
	}
	if len(dstMissing) != 1 {
		t.Fatalf("期望 1 条 dst_missing 记录，实际 %d 条（全部记录: %v）", len(dstMissing), dbMock.statuses())
	}
	if dstMissing[0].SourceKey != "a.txt" {
		t.Errorf("dst_missing 记录的 key = %q, want a.txt", dstMissing[0].SourceKey)
	}
	if dstMissing[0].ErrorMsg == "" {
		t.Errorf("dst_missing 记录应带说明性的 error_msg，实际为空")
	}

	// 4. b.txt 是正常跳过，不应产生 dst_missing（已被上面"只有 1 条"覆盖，这里显式断言）
	for _, r := range dbMock.records {
		if r.SourceKey == "b.txt" && r.Status == sync_db.StatusDstMissing {
			t.Errorf("b.txt 在目标端存在，不应被记为 dst_missing")
		}
	}
}

// TestGateSkipNormalWhenDstExists 验证目标端存在时不会误报 dst_missing。
func TestGateSkipNormalWhenDstExists(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")

	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}
	aObj, _ := src.Head(ctx, "a.txt")

	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{
		"a.txt": {Key: "a.txt", SourceMtime: aObj.Mtime(), SourceSize: aObj.Size(), Status: "success"},
	}}
	dbMock := &mockDbServiceForSync{}

	gateSvc = gateMock
	gateBuf = NewGateRecordBuffer(gateMock, 500, time.Second)
	syncDbService = sync_db.NewAsyncDbService(dbMock)
	syncDbJobID = "test-normal-skip-job"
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

	if n := atomic.LoadInt64(&dstMissingCount); n != 0 {
		t.Errorf("目标端存在时 dstMissingCount = %d, want 0", n)
	}
	for _, r := range dbMock.records {
		if r.Status == sync_db.StatusDstMissing {
			t.Errorf("目标端存在时不应有 dst_missing 记录，实际: %+v", r)
		}
	}
}
