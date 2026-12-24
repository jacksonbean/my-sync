package sync

import (
	"bytes"
	"testing"

	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
)

func TestSignalJobInfoIncludesAllCounters(t *testing.T) {
	oldHandled, oldCopied, oldCopiedBytes := handled, copied, copiedBytes
	oldSkipped, oldFailed, oldDeleted := skipped, failed, deleted
	defer func() {
		handled, copied, copiedBytes = oldHandled, oldCopied, oldCopiedBytes
		skipped, failed, deleted = oldSkipped, oldFailed, oldDeleted
	}()

	progress := utils.NewProgress(true)
	handled = progress.AddCountBar("handled", 0)
	handled.IncrTotal(10)
	copied = progress.AddCountSpinner("copied")
	copied.SetCurrent(3)
	copiedBytes = progress.AddByteSpinner("copied bytes")
	copiedBytes.SetCurrent(30)
	skipped = progress.AddCountSpinner("skipped")
	skipped.SetCurrent(5)
	failed = progress.AddCountSpinner("failed")
	failed.SetCurrent(2)
	deleted = progress.AddCountSpinner("deleted")
	deleted.SetCurrent(4)

	job := signalJobInfo()
	if job.TotalObjects != 10 || job.CopiedObjects != 3 || job.SkippedObjects != 5 ||
		job.FailedObjects != 2 || job.DeletedObjects != 4 || job.TotalBytes != 30 {
		t.Fatalf("signal job counters = %+v", job)
	}
}

func TestCheckAllCountsCheckedObjectOnce(t *testing.T) {
	src, _ := object.CreateStorage("mem", "", "", "", "")
	dst, _ := object.CreateStorage("mem", "", "", "", "")
	for key, content := range map[string]string{"same": "equal", "diff": "source"} {
		if err := src.Put(ctx, key, bytes.NewBufferString(content)); err != nil {
			t.Fatalf("put src %s: %v", key, err)
		}
	}
	if err := dst.Put(ctx, "same", bytes.NewBufferString("equal")); err != nil {
		t.Fatalf("put dst same: %v", err)
	}
	if err := dst.Put(ctx, "diff", bytes.NewBufferString("target")); err != nil {
		t.Fatalf("put dst diff: %v", err)
	}

	config := reviewConfig("")
	config.CheckAll = true
	if err := Sync(src, dst, config); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if got := checked.Current(); got != 2 {
		t.Fatalf("checked = %d, want 2 unique objects", got)
	}
	if got := checkedBytes.Current(); got != 11 {
		t.Fatalf("checkedBytes = %d, want 11 unique bytes", got)
	}
	if copied.Current() != 1 || skipped.Current() != 1 {
		t.Fatalf("copied/skipped = %d/%d, want 1/1", copied.Current(), skipped.Current())
	}
}
