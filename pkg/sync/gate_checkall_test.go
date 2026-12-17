package sync

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// TestCheckAllBypassesGate 验证 --check-all 下即使注入了 gateSvc、且 gate 记录
// 声称 mtime+size 未变，也必须真正做校验，不能被第一层 GateSkip 静默跳过。
func TestCheckAllBypassesGate(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	// 同大小、同 mtime（先后写入同一秒内；即使同秒也必须触发校验），内容不同。
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("bravo"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}
	aObj, _ := src.Head(ctx, "a.txt")
	gateMock := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{
		"a.txt": {Key: "a.txt", SourceMtime: aObj.Mtime(), SourceSize: aObj.Size(), Status: "success"},
	}}
	gateSvc = gateMock
	gateBuf = nil
	syncDbService = nil

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, CheckAll: true}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := readAll(t, dst, "a.txt"); got != "alpha" {
		t.Fatalf("check-all did not repair mismatched content: got %q, want %q", got, "alpha")
	}
}

// TestCheckAllForceUpdateStillCopies 验证 --force-update 不再被 CheckAll 的
// markChecksum 分支抢先跳过：内容一致也必须真正重新复制。
func TestCheckAllForceUpdateStillCopies(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}
	gateSvc = &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	gateBuf = nil
	syncDbService = nil

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, CheckAll: true, ForceUpdate: true}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if n := copied.Current(); n != 1 {
		t.Fatalf("--force-update --check-all copied = %d, want 1 (must not be short-circuited by checksum)", n)
	}
}

func TestCheckAllRejectsGateOn(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
		CheckAll: true, GateMode: "on",
		DbDSN: "mysql://root@127.0.0.1:1/checkall_test",
	}
	err := Sync(src, dst, cfg)
	if err == nil || !strings.Contains(err.Error(), "--check-all") {
		t.Fatalf("--gate=on with --check-all should fail with a clear error, got %v", err)
	}
}

// TestCheckAllRejectsUpdate 验证 --check-all 与 --update 不能在同一个任务里混用：
// --check-all 会自动关闭 gate，而 --update 的普通分支会在目标端较新时先跳过对象，
// 根本不进入 checksum 校验。现在必须在启动阶段直接报错，而不是“校验看起来成功但漏检”。
func TestCheckAllRejectsUpdate(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("source-content"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("dsta-newer-content"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}

	cfg := &Config{Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, CheckAll: true, Update: true}
	err := Sync(src, dst, cfg)
	if err == nil || !strings.Contains(err.Error(), "--check-all") || !strings.Contains(err.Error(), "--update") {
		t.Fatalf("--check-all with --update should fail with a clear error, got %v", err)
	}
	if got := readAll(t, dst, "a.txt"); got != "dsta-newer-content" {
		t.Fatalf("rejected run must not modify the destination, got %q", got)
	}
}
