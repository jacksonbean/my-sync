package sync

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// TestFilesFromCheckpointExactKeyDoesNotExpandPrefix 验证 --files-from 的精确 key
// 在 checkpoint 续跑时只处理这个 key，不会把它当 prefix 展开成其他未列出的对象。
func TestFilesFromCheckpointExactKeyDoesNotExpandPrefix(t *testing.T) {
	src, _ := object.CreateStorage("mem", "ff-src", "", "", "")
	dst, _ := object.CreateStorage("mem", "ff-dst", "", "", "")
	putObjects(t, src, "dir/a", "dir/ab", "dir/abc")

	filesFrom := filepath.Join(t.TempDir(), "files-from.txt")
	if err := os.WriteFile(filesFrom, []byte("dir/a\n"), 0o644); err != nil {
		t.Fatalf("write files-from: %v", err)
	}
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64,
		FilesFrom: filesFrom,
		// 上一次运行在对象处理前中断：该 key 的 checkpoint 状态尚未 ListDone。
		EnableCheckpoint: true, CheckpointFile: t.TempDir(), CheckpointInterval: time.Hour,
	}
	mgr := NewCheckpointManager(src, dst, cfg)
	mgr.checkpoint.PrefixState["dir/a"] = &PrefixState{
		ListDone:      false,
		LastListedKey: "dir/a",
		PendingKeys:   make(map[string]object.Object),
		FailedKeys:    make(map[string]object.Object),
	}
	if err := mgr.Save(mgr.checkpoint); err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}

	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if _, err := dst.Head(ctx, "dir/a"); err != nil {
		t.Fatalf("expected listed key dir/a to be synced: %v", err)
	}
	for _, key := range []string{"dir/ab", "dir/abc"} {
		if _, err := dst.Head(ctx, key); err == nil {
			t.Fatalf("unlisted prefix-sibling %q was synced by files-from checkpoint resume", key)
		}
	}
}
