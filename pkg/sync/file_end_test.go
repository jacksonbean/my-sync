package sync

import (
	"bytes"
	"math"
	"os"
	"testing"

	"github.com/juicedata/juicefs/pkg/object"
)

// TestFileSourceEndInclusive 验证 file 源走 ListAllWithDelimiter 时 --end 也是
// 包含边界，与 --scan/S3 等后端一致。此前 >= 的写法会让最后一个 key 被漏掉。
func TestFileSourceEndInclusive(t *testing.T) {
	os.Args = []string{}
	src, err := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	if err != nil {
		t.Fatalf("create src: %s", err)
	}
	dst, err := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	if err != nil {
		t.Fatalf("create dst: %s", err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if err := src.Put(ctx, key, bytes.NewReader([]byte(key))); err != nil {
			t.Fatalf("put %s: %s", key, err)
		}
	}
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
		Quiet: true, End: "b",
	}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("sync: %s", err)
	}
	for _, key := range []string{"a", "b"} {
		if got := readAll(t, dst, key); got != key {
			t.Fatalf("dst %s = %q, want %q (--end is inclusive)", key, got, key)
		}
	}
	if _, err := dst.Head(ctx, "c"); err == nil {
		t.Fatal("key after --end must not be synced")
	}
}

// TestFileLimitCleansListing 验证 --limit 提前结束正常路径时，排空 listing 流
// 的清理逻辑不会死锁，且仍只复制限额内的对象。
func TestFileLimitCleansListing(t *testing.T) {
	os.Args = []string{}
	src, err := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	if err != nil {
		t.Fatalf("create src: %s", err)
	}
	dst, err := object.CreateStorage("file", t.TempDir()+"/", "", "", "")
	if err != nil {
		t.Fatalf("create dst: %s", err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if err := src.Put(ctx, key, bytes.NewReader([]byte(key))); err != nil {
			t.Fatalf("put %s: %s", key, err)
		}
	}
	cfg := &Config{Threads: 1, ListThreads: 1, Limit: 1, MaxSize: math.MaxInt64, Quiet: true}
	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("sync: %s", err)
	}
	n := 0
	for _, key := range []string{"a", "b", "c"} {
		if _, err := dst.Head(ctx, key); err == nil {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("--limit=1 copied %d objects, want 1", n)
	}
}
