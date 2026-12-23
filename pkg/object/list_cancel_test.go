package object

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func cancelTestObj(key string, isDir bool) Object {
	return &obj{key: key, size: 1, mtime: time.Unix(1700000000, 0), isDir: isDir}
}

// countGoroutinesContaining counts goroutine stacks containing needle.
func countGoroutinesContaining(needle string) int {
	buf := make([]byte, 4<<20)
	n := runtime.Stack(buf, true)
	count := 0
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, needle) {
			count++
		}
	}
	return count
}

func waitNoMoreGoroutines(t *testing.T, needle string, baseline int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		after := countGoroutinesContaining(needle)
		if after <= baseline {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 4<<20)
			n := runtime.Stack(buf, true)
			t.Fatalf("goroutine leak: %d goroutine(s) still contain %q (baseline %d)\n%s", after, needle, baseline, buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// nestedListStore returns a tree with many top-level directories, each with a
// nested subdirectory and a file. Total emitted entries exceed the internal
// 10240 buffer of ListAllWithDelimiter so the walk goroutine blocks on send and
// directory workers are left waiting on their condvars.
type nestedListStore struct {
	ObjectStorage
	dirs int
}

func (s *nestedListStore) String() string { return "nested://test" }

func (s *nestedListStore) List(ctx context.Context, prefix, marker, token, delimiter string, limit int64, followLink bool) ([]Object, bool, string, error) {
	if delimiter != "/" {
		return nil, false, "", notSupported
	}
	switch {
	case prefix == "":
		out := make([]Object, 0, s.dirs)
		for i := 0; i < s.dirs; i++ {
			out = append(out, cancelTestObj(fmt.Sprintf("d%05d/", i), true))
		}
		return out, false, "", nil
	case strings.HasSuffix(prefix, "/s/"):
		base := strings.TrimSuffix(prefix, "/")
		return []Object{
			cancelTestObj(base+"/a", false),
			cancelTestObj(base+"/b", false),
		}, false, "", nil
	case strings.HasSuffix(prefix, "/"):
		base := strings.TrimSuffix(prefix, "/")
		return []Object{
			cancelTestObj(base+"/f", false),
			cancelTestObj(base+"/s/", true),
		}, false, "", nil
	}
	return nil, false, "", nil
}

func TestListAllWithDelimiterCancelStopsWorkers(t *testing.T) {
	baseline := countGoroutinesContaining("ListAllWithDelimiter.func")
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := ListAllWithDelimiter(ctx, &nestedListStore{dirs: 10300}, "", "", "", true)
	if err != nil {
		t.Fatalf("ListAllWithDelimiter: %v", err)
	}
	for i := 0; i < 5; i++ {
		select {
		case o, ok := <-ch:
			if !ok || o == nil {
				t.Fatalf("channel closed/nil object before cancellation (i=%d)", i)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out reading initial objects")
		}
	}
	cancel()
	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ListAllWithDelimiter channel did not close after cancellation")
	}
	waitNoMoreGoroutines(t, "ListAllWithDelimiter.func", baseline)
}

// earlyEndListStore returns entries that are not sorted by key, so the consumer
// returns at --end while a worker has already prefetched a directory that the
// consumer never reaches. Workers must still be stopped on that nil return.
type earlyEndListStore struct {
	ObjectStorage
}

func (s *earlyEndListStore) String() string { return "earlyend://test" }

func (s *earlyEndListStore) List(ctx context.Context, prefix, marker, token, delimiter string, limit int64, followLink bool) ([]Object, bool, string, error) {
	switch prefix {
	case "":
		return []Object{
			cancelTestObj("zzz", false),
			cancelTestObj("a/", true),
		}, false, "", nil
	case "a/":
		return []Object{cancelTestObj("a/x", false)}, false, "", nil
	}
	return nil, false, "", nil
}

func TestListAllWithDelimiterEndStopsWorkers(t *testing.T) {
	baseline := countGoroutinesContaining("ListAllWithDelimiter.func")
	ch, err := ListAllWithDelimiter(context.Background(), &earlyEndListStore{}, "", "", "b", true)
	if err != nil {
		t.Fatalf("ListAllWithDelimiter: %v", err)
	}
	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ListAllWithDelimiter channel did not close after --end early return")
	}
	waitNoMoreGoroutines(t, "ListAllWithDelimiter.func", baseline)
}

// rawListAllMock returns a channel whose producer sends with plain channel
// sends (it does not observe ctx), like a ListAll implementation that predates
// cancellation support. Wrappers must drain such a channel after cancellation
// so its sender is not left blocked forever.
type rawListAllMock struct {
	ObjectStorage
	keyPrefix string
	count     int
	sent      atomic.Int64
	done      chan struct{}
	once      sync.Once
}

func newRawListAllMock(keyPrefix string, count int) *rawListAllMock {
	return &rawListAllMock{keyPrefix: keyPrefix, count: count, done: make(chan struct{})}
}

func (m *rawListAllMock) String() string { return "rawmock://" }

func (m *rawListAllMock) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan Object, error) {
	ch := make(chan Object)
	go func() {
		defer m.once.Do(func() { close(m.done) })
		defer close(ch)
		for i := 0; i < m.count; i++ {
			ch <- cancelTestObj(fmt.Sprintf("%s%05d", m.keyPrefix, i), false)
			m.sent.Add(1)
		}
	}()
	return ch, nil
}

func waitMockDone(t *testing.T, m *rawListAllMock) {
	t.Helper()
	select {
	case <-m.done:
	case <-time.After(5 * time.Second):
		t.Fatalf("ListAll producer is still blocked after cancellation (sent=%d/%d)", m.sent.Load(), m.count)
	}
}

func drainChannelWithin(t *testing.T, ch <-chan Object, timeout time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatal("channel did not close after cancellation")
	}
}

func TestWithPrefixListAllCancelUnblocksSender(t *testing.T) {
	baseline := countGoroutinesContaining("forwardListAll")
	mock := newRawListAllMock("pre/", 20000)
	wrapped := WithPrefix(mock, "pre/")
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := wrapped.ListAll(ctx, "", "", true)
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	select {
	case o := <-ch:
		if o == nil || o.Key() != "00000" {
			t.Fatalf("unexpected first object: %#v", o)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first object")
	}
	cancel()
	drainChannelWithin(t, ch, 5*time.Second)
	waitMockDone(t, mock)
	if got := mock.sent.Load(); got != int64(mock.count) {
		t.Fatalf("producer sent %d/%d objects after cancellation", got, mock.count)
	}
	waitNoMoreGoroutines(t, "forwardListAll", baseline)
}

func TestChunkedEncryptedListAllCancelUnblocksSender(t *testing.T) {
	dc, err := NewDataEncryptor(NewRSAEncryptor(rsaKey), AES256GCM_RSA)
	if err != nil {
		t.Fatalf("NewDataEncryptor: %v", err)
	}
	baseline := countGoroutinesContaining("forwardListAll")
	mock := newRawListAllMock("k", 20000)
	wrapped := NewChunkedEncrypted(mock, dc)
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := wrapped.ListAll(ctx, "", "", true)
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	select {
	case o := <-ch:
		if o == nil || o.Key() != "k00000" {
			t.Fatalf("unexpected first object: %#v", o)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first object")
	}
	cancel()
	drainChannelWithin(t, ch, 5*time.Second)
	waitMockDone(t, mock)
	waitNoMoreGoroutines(t, "forwardListAll", baseline)
}

func TestShardedListAllCancelStopsSources(t *testing.T) {
	baseline := countGoroutinesContaining("forwardListAll")
	m1 := newRawListAllMock("a", 20000)
	m2 := newRawListAllMock("b", 20000)
	s := &sharded{stores: []ObjectStorage{m1, m2}}
	ctx, cancel := context.WithCancel(context.Background())
	ch, err := s.ListAll(ctx, "", "", true)
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	for i := 0; i < 5; i++ {
		select {
		case o, ok := <-ch:
			if !ok || o == nil {
				t.Fatalf("channel closed/nil object before cancellation (i=%d)", i)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for initial objects")
		}
	}
	cancel()
	drainChannelWithin(t, ch, 5*time.Second)
	waitMockDone(t, m1)
	waitMockDone(t, m2)
	waitNoMoreGoroutines(t, "forwardListAll", baseline)
}

// failedListAllMock 模拟已经返回 channel、随后异步报告 listing 失败的后端。
type failedListAllMock struct {
	ObjectStorage
}

func (m *failedListAllMock) String() string { return "failed-list://" }
func (m *failedListAllMock) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan Object, error) {
	ch := make(chan Object, 1)
	ch <- nil
	close(ch)
	return ch, nil
}

func TestShardedListAllPropagatesInitialSourceError(t *testing.T) {
	healthy := newRawListAllMock("b", 1)
	s := &sharded{stores: []ObjectStorage{healthy, &failedListAllMock{}}}
	ch, err := s.ListAll(context.Background(), "", "", true)
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	var sawError bool
	for o := range ch {
		if o == nil {
			sawError = true
		}
	}
	if !sawError {
		t.Fatal("sharded listing must propagate a shard failure instead of returning partial success")
	}
	waitMockDone(t, healthy)
}

func TestShardedListAllPropagatesLaterSourceError(t *testing.T) {
	failing := make(chan Object, 2)
	failing <- cancelTestObj("a1", false)
	failing <- nil
	close(failing)
	store := &rawChannelListStore{ch: failing}
	healthy := newRawListAllMock("b", 1)
	s := &sharded{stores: []ObjectStorage{store, healthy}}
	ch, err := s.ListAll(context.Background(), "", "", true)
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	var sawError bool
	for o := range ch {
		if o == nil {
			sawError = true
		}
	}
	if !sawError {
		t.Fatal("sharded listing must propagate a later shard failure")
	}
	waitMockDone(t, healthy)
}

type rawChannelListStore struct {
	ObjectStorage
	ch <-chan Object
}

func (s *rawChannelListStore) String() string { return "raw-channel://" }
func (s *rawChannelListStore) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan Object, error) {
	return s.ch, nil
}
