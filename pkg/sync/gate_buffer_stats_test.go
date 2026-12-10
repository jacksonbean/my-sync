package sync

import (
	"fmt"
	"sync"
	"testing"
	"time"

	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

// fakeGateSvc 是 DbGateService 的最小实现，只关心 BatchSaveRecords 的成功/失败。
type fakeGateSvc struct {
	mu      sync.Mutex
	fail    bool
	batches [][]*sync_db.SyncRecordV2
}

func (f *fakeGateSvc) GetRecord(string) (*sync_db.SyncRecordV2, error) { return nil, nil }

func (f *fakeGateSvc) GetRecords(keys []string) (map[string]*sync_db.SyncRecordV2, error) {
	return map[string]*sync_db.SyncRecordV2{}, nil
}

func (f *fakeGateSvc) SaveRecord(*sync_db.SyncRecordV2) error { return nil }

func (f *fakeGateSvc) BatchSaveRecords(recs []*sync_db.SyncRecordV2) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail {
		return fmt.Errorf("simulated db write failure")
	}
	f.batches = append(f.batches, recs)
	return nil
}

func (f *fakeGateSvc) Close() error { return nil }

func newRec(key string) *sync_db.SyncRecordV2 {
	return &sync_db.SyncRecordV2{
		Key:         key,
		SourceMtime: time.Now(),
		Status:      "success",
	}
}

// TestGateRecordBufferStatsSaved 覆盖写入可观测性：全部落库时 saved=3、dropped=0。
// flushInterval 传 1 小时，保证只有 Close() 触发刷盘，计数不被定时刷盘打散。
func TestGateRecordBufferStatsSaved(t *testing.T) {
	svc := &fakeGateSvc{}
	buf := NewGateRecordBuffer(svc, 500, time.Hour)
	for _, k := range []string{"a.txt", "b.txt", "c.txt"} {
		buf.Add(newRec(k))
	}
	if err := buf.Close(); err != nil {
		t.Fatalf("close: %s", err)
	}

	saved, dropped := buf.Stats()
	if saved != 3 || dropped != 0 {
		t.Fatalf("Stats() = (saved=%d, dropped=%d), want (3, 0)", saved, dropped)
	}
	svc.mu.Lock()
	got := 0
	for _, b := range svc.batches {
		got += len(b)
	}
	svc.mu.Unlock()
	if got != 3 {
		t.Fatalf("db received %d records, want 3", got)
	}
}

// TestGateRecordBufferStatsDropped 覆盖"DB 写失败时记录被丢弃且可被看见"：
// 丢弃既不能静默（saved 必须为 0），也必须计数（dropped=2），否则收尾告警永远不会触发。
func TestGateRecordBufferStatsDropped(t *testing.T) {
	svc := &fakeGateSvc{fail: true}
	buf := NewGateRecordBuffer(svc, 500, time.Hour)
	buf.Add(newRec("a.txt"))
	buf.Add(newRec("b.txt"))
	if err := buf.Close(); err == nil {
		t.Fatalf("close: want error when BatchSaveRecords fails, got nil")
	}

	saved, dropped := buf.Stats()
	if saved != 0 || dropped != 2 {
		t.Fatalf("Stats() = (saved=%d, dropped=%d), want (0, 2)", saved, dropped)
	}
}

// TestGateRecordBufferStatsPartialDrop 覆盖一部分批次成功、一部分失败的场景，
// 断言两个计数各自独立累加（不是"要么全成功要么全丢"）。
func TestGateRecordBufferStatsPartialDrop(t *testing.T) {
	svc := &fakeGateSvc{}
	buf := NewGateRecordBuffer(svc, 1, time.Hour) // limit=1 → 每次 Add 后立刻触发 Flush
	buf.Add(newRec("a.txt"))
	if err := buf.Flush(); err != nil {
		t.Fatalf("first flush: %s", err)
	}
	svc.mu.Lock()
	svc.fail = true
	svc.mu.Unlock()
	buf.Add(newRec("b.txt"))
	if err := buf.Flush(); err == nil {
		t.Fatalf("second flush: want error, got nil")
	}
	if err := buf.Close(); err != nil {
		t.Fatalf("close: %s", err)
	}

	saved, dropped := buf.Stats()
	if saved != 1 || dropped != 1 {
		t.Fatalf("Stats() = (saved=%d, dropped=%d), want (1, 1)", saved, dropped)
	}
}

// TestGateRecordBufferStatsNilSafe 保证收尾代码可以对 nil 缓冲直接调 Stats()。
func TestGateRecordBufferStatsNilSafe(t *testing.T) {
	var buf *GateRecordBuffer
	saved, dropped := buf.Stats()
	if saved != 0 || dropped != 0 {
		t.Fatalf("nil Stats() = (saved=%d, dropped=%d), want (0, 0)", saved, dropped)
	}
}

// TestGateRecordBufferAddAfterCloseIsCounted 覆盖"关闭后仍在投递"的路径：
// abortSync 下 Sync() 不等 worker 就返回（listing goroutine 可能还在发送，不能 close(tasks)），
// 随后 deferred 的 gateBuf.Close() 置 closed=true，此时仍在跑的 worker 调
// RecordSuccess/RecordFailure 的记录会被丢弃。
// 这些记录必须计入 dropped，否则收尾的 "Gate records: N saved, M dropped" 会低报真实丢失量，
// "saved==0 && dropped==0 && copied>0" 那条不变量告警也会被漏掉。
func TestGateRecordBufferAddAfterCloseIsCounted(t *testing.T) {
	svc := &fakeGateSvc{}
	buf := NewGateRecordBuffer(svc, 500, time.Hour)
	buf.Add(newRec("before.txt"))
	if err := buf.Close(); err != nil {
		t.Fatalf("close: %s", err)
	}

	// 关闭后投递的两条：既不能落库，也必须计入 dropped。
	buf.Add(newRec("after1.txt"))
	buf.Add(newRec("after2.txt"))

	saved, dropped := buf.Stats()
	if saved != 1 || dropped != 2 {
		t.Fatalf("Stats() = (saved=%d, dropped=%d), want (1, 2)", saved, dropped)
	}
	svc.mu.Lock()
	got := 0
	for _, b := range svc.batches {
		got += len(b)
	}
	svc.mu.Unlock()
	if got != 1 {
		t.Fatalf("db received %d records, want 1（关闭后的记录不得落库）", got)
	}
}
