package sync

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestFilesFromScannerError：--files-from 读取失败（超长行触发 bufio.Scanner
// ErrTooLong）必须返回错误并让运行失败，不能静默处理到一半就成功结束。
func TestFilesFromScannerError(t *testing.T) {
	src := newMetaMemStore("ffscan-src")
	dst := newMetaMemStore("ffscan-dst")
	src.put(t, "a", "aaa", "text/plain", nil)
	listPath := filepath.Join(t.TempDir(), "files-from.txt")
	if err := os.WriteFile(listPath, []byte(strings.Repeat("x", 70*1024)+"\n"), 0o644); err != nil {
		t.Fatalf("write list: %v", err)
	}
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, Quiet: true,
		FilesFrom: listPath,
	}
	err := Sync(src, dst, cfg)
	if err == nil || !strings.Contains(err.Error(), "read") {
		t.Fatalf("expected scanner read error from --files-from, got: %v", err)
	}
}

// TestFilesFromHeadErrorCountsFailed：--files-from 某个 key 的源端 Head 失败必须
// 计入 failed 并让退出码非 0，不能只打一行 warning 后继续成功。
func TestFilesFromHeadErrorCountsFailed(t *testing.T) {
	base := newMetaMemStore("fferr-src")
	base.put(t, "good", "aaa", "text/plain", nil)
	base.put(t, "bad", "bbb", "text/plain", nil)
	flaky := newFlakyHeadStore(base)
	flaky.failures["bad"] = 1 // 一次 Head 429；produceSingleObject 不做重试
	dst := newMetaMemStore("fferr-dst")
	listPath := filepath.Join(t.TempDir(), "files-from.txt")
	if err := os.WriteFile(listPath, []byte("good\nbad\n"), 0o644); err != nil {
		t.Fatalf("write list: %v", err)
	}
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, Quiet: true,
		FilesFrom: listPath,
	}
	err := Sync(flaky, dst, cfg)
	if err == nil {
		t.Fatal("--files-from Head error must make Sync fail")
	}
	if failed == nil || failed.Current() != 1 {
		t.Fatalf("failed count = %v, want 1", failed)
	}
	if _, e := dst.Head(ctx, "good"); e != nil {
		t.Fatalf("good key should still be synced: %v", e)
	}
}
