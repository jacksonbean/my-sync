package sync

import (
	"bytes"
	"math"
	"os"
	"testing"

	"github.com/juicedata/juicefs/pkg/object"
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

// TestHierarchicalListingSuccess 验证 --list-threads > 1 的正常路径：目录分片
// listing 后所有子目录对象都能发送到 worker，且新增的 producer 清理逻辑不会
// 在正常完成时死锁/漏掉 channel 内容。
func TestHierarchicalListingSuccess(t *testing.T) {
	os.Args = []string{}
	src, err := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	if err != nil {
		t.Fatalf("create src: %s", err)
	}
	dst, err := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	if err != nil {
		t.Fatalf("create dst: %s", err)
	}
	keys := []string{"a/one.dat", "a/two.dat", "a/b/deep.dat", "z.dat"}
	for _, key := range keys {
		if err := src.Put(ctx, key, bytes.NewReader([]byte(key))); err != nil {
			t.Fatalf("put %s: %s", key, err)
		}
	}
	cfg := &Config{Threads: 2, ListThreads: 2, ListDepth: 2, Limit: -1, MaxSize: math.MaxInt64, Quiet: true}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("hierarchical listing sync: %s", err)
	}
	for _, key := range keys {
		if got := readAll(t, dst, key); got != key {
			t.Fatalf("dst %s = %q, want %q", key, got, key)
		}
	}
}

// TestHierarchicalListingFallsBackWhenDelimiterUnsupported 验证层级 listing 的
// store.List 返回 ErrNotSUP 时会真正退回单线程 listing。此前 listCommonPrefix
// 在 goroutine 里把错误转成 nil 哨兵，fallback 分支永不触发，导致不支持
// delimiter listing 的后端以 listing failed 失败。
func TestHierarchicalListingFallsBackWhenDelimiterUnsupported(t *testing.T) {
	os.Args = []string{}
	src := newMetaMemStore("hier-fallback-src")
	src.put(t, "a/one.dat", "aaa", "text/plain", nil)
	src.put(t, "a/two.dat", "bbb", "text/plain", nil)
	src.put(t, "z.dat", "zzz", "text/plain", nil)
	dst := newMetaMemStore("hier-fallback-dst")
	cfg := &Config{Threads: 1, ListThreads: 2, ListDepth: 2, Limit: -1, MaxSize: math.MaxInt64, Quiet: true}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("hierarchical listing fallback failed: %s", err)
	}
	for _, key := range []string{"a/one.dat", "a/two.dat", "z.dat"} {
		if _, err := dst.Head(ctx, key); err != nil {
			t.Fatalf("fallback did not sync %s: %v", key, err)
		}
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
