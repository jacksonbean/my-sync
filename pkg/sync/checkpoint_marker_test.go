package sync

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
)

// TestCheckpointSerializationPreservesSizeMarkers 验证 checkpoint 序列化不会丢掉
// markChecksum / markDeleteDst 的包装：必须保存原对象大小和 marker，恢复后
// Size() 仍是 marker，withoutSize() 能还原真实大小。
func TestCheckpointSerializationPreservesSizeMarkers(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha"))); err != nil {
		t.Fatalf("put: %s", err)
	}
	obj, err := src.Head(ctx, "a.txt")
	if err != nil {
		t.Fatalf("head: %s", err)
	}
	for _, marker := range []int64{markChecksum, markDeleteDst} {
		m := marshalCheckpointObject(withSize(obj, marker))
		data, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("json marshal marker %d: %s", marker, err)
		}
		var decoded map[string]interface{}
		if err := json.Unmarshal(data, &decoded); err != nil {
			t.Fatalf("json unmarshal marker %d: %s", marker, err)
		}
		restored := unmarshalCheckpointObject(decoded)
		if restored == nil {
			t.Fatalf("marker %d restored as nil", marker)
		}
		if restored.Size() != marker {
			t.Errorf("marker %d: restored.Size() = %d", marker, restored.Size())
		}
		base := withoutSize(restored)
		if base.Size() != obj.Size() {
			t.Errorf("marker %d: withoutSize().Size() = %d, want %d", marker, base.Size(), obj.Size())
		}
		if base.Key() != "a.txt" {
			t.Errorf("marker %d: restored key = %q", marker, base.Key())
		}
	}
}

// TestCheckAllCheckpointResumePendingMarkChecksum 端到端复现：
// --check-all 的 pending markChecksum 任务写入 checkpoint 后恢复，必须仍然做
// 内容校验并修复目标端差异；修复前 -4 被当成 size 存盘，恢复后零字节比较
// 会判 equal、记 skipped 并 exit 0。
func TestCheckAllCheckpointResumePendingMarkChecksum(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("aaaa"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("bbbb"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}
	obj, err := src.Head(ctx, "a.txt")
	if err != nil {
		t.Fatalf("head: %s", err)
	}
	cfg := &Config{
		Threads: 1, ListThreads: 1, Limit: -1, MaxSize: math.MaxInt64, Quiet: true,
		CheckAll: true, EnableCheckpoint: true, CheckpointFile: t.TempDir(), CheckpointInterval: time.Hour,
	}
	// 模拟上次运行停在同大小对象的 checksum 校验任务之前：root prefix 已完成 listing，
	// 只剩一个 markChecksum pending 任务。
	mgr := NewCheckpointManager(src, dst, cfg)
	mgr.checkpoint.PrefixState[""] = &PrefixState{
		ListDone:      true,
		LastListedKey: "a.txt",
		PendingKeys:   map[string]object.Object{"a.txt": withSize(obj, markChecksum)},
		FailedKeys:    map[string]object.Object{},
	}
	if err := mgr.Save(mgr.checkpoint); err != nil {
		t.Fatalf("save checkpoint: %s", err)
	}

	if err := Sync(src, dst, cfg); err != nil {
		t.Fatalf("Sync: %s", err)
	}
	if got := readAll(t, dst, "a.txt"); got != "aaaa" {
		t.Fatalf("check-all must detect/resume the same-size mismatch and copy source content; dst=%q", got)
	}
}

// TestCompObjBinaryRejectsNegativeSize 验证负 size 不再被当成零字节相等：
// 若旧 checkpoint 只剩 -4 且没有 marker，checkSum 必须报错失败，不能静默 skipped。
func TestCompObjBinaryRejectsNegativeSize(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	if err := src.Put(ctx, "a.txt", bytes.NewReader([]byte("aaaa"))); err != nil {
		t.Fatalf("put src: %s", err)
	}
	if err := dst.Put(ctx, "a.txt", bytes.NewReader([]byte("bbbb"))); err != nil {
		t.Fatalf("put dst: %s", err)
	}
	obj, err := src.Head(ctx, "a.txt")
	if err != nil {
		t.Fatalf("head: %s", err)
	}
	// 模拟旧 checkpoint 的损坏形态：普通对象、size=-4（无 objWithSize 包装）。
	bad := &objWithSize{Object: withoutSize(obj), nsize: markChecksum}
	if _, err := compObjBinary(src, dst, "a.txt", make(chan struct{}), bad); err == nil {
		t.Fatal("negative checksum length must return an error, not equal")
	}
}
