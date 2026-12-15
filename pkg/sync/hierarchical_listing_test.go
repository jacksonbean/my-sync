package sync

import (
	"math"
	"os"
	"testing"
)

// TestHierarchicalListingErrorFails 验证 --list-threads > 1 时，层级 listing
// 的 store.List 错误会以 nil 哨兵传到 produce 并让 Sync 返回错误，而不是只打
// 一行 ERROR 后按“0 个对象”成功退出。
func TestHierarchicalListingErrorFails(t *testing.T) {
	os.Args = []string{}
	src := newMetaMemStore("hier-list-src")
	src.put(t, "a/one.dat", "aaa", "text/plain", nil)
	src.put(t, "a/two.dat", "bbb", "text/plain", nil)
	dst := newMetaMemStore("hier-list-dst")
	failing := &failingListStore{metaMemStore: src}

	cfg := &Config{Threads: 1, ListThreads: 2, ListDepth: 2, Limit: -1, MaxSize: math.MaxInt64, Quiet: true}
	if err := Sync(failing, dst, cfg); err == nil {
		t.Fatal("hierarchical listing error must fail Sync, got nil")
	}
}

// TestHierarchicalListingStartEndFallback 验证 --list-threads > 1 搭配 --start/--end
// 时仍能精确过滤范围（自动退回单线程 listing）。
func TestHierarchicalListingStartEndFallback(t *testing.T) {
	os.Args = []string{}
	src := newMetaMemStore("hier-range-src")
	src.put(t, "a", "aaa", "text/plain", nil)
	src.put(t, "b", "bbb", "text/plain", nil)
	src.put(t, "c", "ccc", "text/plain", nil)
	dst := newMetaMemStore("hier-range-dst")

	cfg := &Config{
		Threads: 1, ListThreads: 2, ListDepth: 2, Limit: -1, MaxSize: math.MaxInt64, Quiet: true,
		Start: "b", End: "b",
	}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if _, err := dst.Head(ctx, "b"); err != nil {
		t.Fatalf("expected only key b to be synced, but Head(b) failed: %v", err)
	}
	for _, key := range []string{"a", "c"} {
		if _, err := dst.Head(ctx, key); err == nil {
			t.Fatalf("out-of-range key %q was synced by --list-threads>1 --start/--end", key)
		}
	}
}
