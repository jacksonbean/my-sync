package sync

import (
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// subSecondObj 是一个 mtime 带亚秒精度的对象（本地文件系统的典型情况）。
type subSecondObj struct {
	object.Object
	mtime time.Time
}

func (o *subSecondObj) Mtime() time.Time { return o.mtime }

// TestGateRecordsTruncateSourceMtime 验证写进 gate 的 source_mtime 一定是整秒。
// MySQL 的 DATETIME 列写入小数秒时会四舍五入（11:43:29.676 → 11:43:30），
// 而 firstGate 按「截断到秒」比较；不截断就会让第一层门卫对亚秒 mtime 永远失效。
func TestGateRecordsTruncateSourceMtime(t *testing.T) {
	base := time.Date(2026, 12, 23, 11, 43, 29, 676_000_000, time.Local)
	obj := &subSecondObj{Object: &obj{key: "a.txt", size: 6}, mtime: base}

	gate := &mockDbGateService{records: map[string]*sync_db.SyncRecordV2{}}
	buf := NewGateRecordBuffer(gate, 10, time.Hour)

	RecordSuccess(buf, obj, 0)
	RecordSkip(buf, obj, 6)
	RecordFailure(buf, obj, nil, 0)
	if err := buf.Close(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	rec := gate.getRecord("a.txt")
	if rec == nil {
		t.Fatal("expected a gate record")
	}
	if rec.SourceMtime.Nanosecond() != 0 {
		t.Fatalf("gate source_mtime must be truncated to whole seconds, got %s", rec.SourceMtime.Format(time.RFC3339Nano))
	}
	if !rec.SourceMtime.Equal(base.Truncate(time.Second)) {
		t.Fatalf("gate source_mtime = %s, want %s", rec.SourceMtime, base.Truncate(time.Second))
	}
}

// TestFirstGateHitsWithTruncatedBaseline 验证按截断口径写入的基线能被第一层命中。
func TestFirstGateHitsWithTruncatedBaseline(t *testing.T) {
	base := time.Date(2026, 12, 23, 11, 43, 29, 676_000_000, time.Local)
	obj := &subSecondObj{Object: &obj{key: "a.txt", size: 6}, mtime: base}
	rec := &sync_db.SyncRecordV2{
		Key:         "a.txt",
		SourceMtime: base.Truncate(time.Second),
		SourceSize:  6,
		Status:      "success",
	}
	if got := firstGate(obj, rec, false); got != sync_db.GateSkip {
		t.Fatalf("firstGate = %v, want GateSkip", got)
	}
	// MySQL 四舍五入后的基线（+1s）必须判为「变了」，这正是修复前的问题表现。
	rounded := &sync_db.SyncRecordV2{
		Key:         "a.txt",
		SourceMtime: base.Truncate(time.Second).Add(time.Second),
		SourceSize:  6,
		Status:      "success",
	}
	if got := firstGate(obj, rounded, false); got == sync_db.GateSkip {
		t.Fatal("a rounded-up baseline must not fast-skip (it would silently hide a real mtime change)")
	}
}
