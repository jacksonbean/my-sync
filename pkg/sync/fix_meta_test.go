/*
 * JuiceFS, Copyright 2018 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package sync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
	"github.com/juicedata/juicefs/pkg/utils"
)

// metaTestObj implements object.Object with content-type and metadata,
// which the built-in mem/file storages do not provide.
type metaTestObj struct {
	key         string
	size        int64
	mtime       time.Time
	contentType string
	metadata    map[string]string
}

func (o *metaTestObj) Key() string                 { return o.key }
func (o *metaTestObj) Size() int64                 { return o.size }
func (o *metaTestObj) Mtime() time.Time            { return o.mtime }
func (o *metaTestObj) IsDir() bool                 { return false }
func (o *metaTestObj) IsSymlink() bool             { return false }
func (o *metaTestObj) StorageClass() string        { return "" }
func (o *metaTestObj) Status() string              { return "" }
func (o *metaTestObj) ContentType() string         { return o.contentType }
func (o *metaTestObj) Metadata() map[string]string { return o.metadata }

type metaObj struct {
	data        []byte
	mtime       time.Time
	contentType string
	metadata    map[string]string
}

// metaMemStore is an in-memory ObjectStorage that preserves ContentType and
// user-defined metadata and implements object.MetadataPutter. It is safe for
// concurrent use. latency simulates per-request network RTT.
type metaMemStore struct {
	object.DefaultObjectStorage
	mu      sync.RWMutex
	name    string
	latency time.Duration
	objects map[string]*metaObj
}

func newMetaMemStore(name string) *metaMemStore {
	return &metaMemStore{name: name, objects: make(map[string]*metaObj)}
}

func (m *metaMemStore) String() string { return "metamem://" + m.name }

func (m *metaMemStore) simulateRTT() {
	if m.latency > 0 {
		time.Sleep(m.latency)
	}
}

func (m *metaMemStore) Head(ctx context.Context, key string) (object.Object, error) {
	m.simulateRTT()
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.objects[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return &metaTestObj{
		key:         key,
		size:        int64(len(o.data)),
		mtime:       o.mtime,
		contentType: o.contentType,
		metadata:    o.metadata,
	}, nil
}

func (m *metaMemStore) Get(ctx context.Context, key string, off, limit int64, getters ...object.AttrGetter) (io.ReadCloser, error) {
	m.simulateRTT()
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.objects[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	data := o.data
	if off > int64(len(data)) {
		off = int64(len(data))
	}
	data = data[off:]
	if limit > 0 && limit < int64(len(data)) {
		data = data[:limit]
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (m *metaMemStore) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) error {
	return m.PutWithMeta(ctx, key, in, object.ObjectMeta{})
}

func (m *metaMemStore) PutWithMeta(ctx context.Context, key string, in io.Reader, meta object.ObjectMeta, getters ...object.AttrGetter) error {
	m.simulateRTT()
	data, err := io.ReadAll(in)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = &metaObj{data: data, mtime: time.Now(), contentType: meta.ContentType, metadata: meta.Metadata}
	return nil
}

func (m *metaMemStore) Delete(ctx context.Context, key string, getters ...object.AttrGetter) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

func (m *metaMemStore) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan object.Object, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) && k > marker {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	objs := make([]object.Object, 0, len(keys))
	for _, k := range keys {
		o := m.objects[k]
		objs = append(objs, &metaTestObj{
			key:         k,
			size:        int64(len(o.data)),
			mtime:       o.mtime,
			contentType: o.contentType,
			metadata:    o.metadata,
		})
	}
	ch := make(chan object.Object)
	go func() {
		defer close(ch)
		for _, o := range objs {
			select {
			case ch <- o:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch, nil
}

func (m *metaMemStore) put(t *testing.T, key, data, contentType string, metadata map[string]string) {
	t.Helper()
	err := m.PutWithMeta(ctx, key, bytes.NewReader([]byte(data)), object.ObjectMeta{
		ContentType: contentType,
		Metadata:    metadata,
	})
	if err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func headOrFatal(t *testing.T, store object.ObjectStorage, key string) object.Object {
	t.Helper()
	o, err := store.Head(ctx, key)
	if err != nil {
		t.Fatalf("Head %s: %v", key, err)
	}
	return o
}

func getData(t *testing.T, store object.ObjectStorage, key string) string {
	t.Helper()
	r, err := store.Get(ctx, key, 0, -1)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return string(data)
}

func TestFixMetaOnly(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")

	// same size, different ContentType -> should be fixed
	src.put(t, "fix.jpg", "data1234", "image/jpeg", map[string]string{"x-meta": "a"})
	dst.put(t, "fix.jpg", "data1234", "application/octet-stream", nil)

	// same size, same ContentType -> skipped, dst user metadata untouched
	src.put(t, "same.txt", "hello", "text/plain", map[string]string{"k": "src"})
	dst.put(t, "same.txt", "hello", "text/plain", map[string]string{"k": "dst"})

	// different size -> skipped even though ContentType differs
	src.put(t, "diff.bin", "12345", "image/png", nil)
	dst.put(t, "diff.bin", "123", "application/octet-stream", nil)

	// missing on dst -> error branch, no panic
	src.put(t, "missing.txt", "x", "text/plain", nil)

	if err := fixMetaOnly(src, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 4}); err != nil {
		t.Fatalf("fixMetaOnly: %v", err)
	}

	// fixed: ContentType and user metadata copied from src, data unchanged
	fixed := headOrFatal(t, dst, "fix.jpg")
	if fixed.ContentType() != "image/jpeg" {
		t.Fatalf("expect ContentType image/jpeg, got %q", fixed.ContentType())
	}
	if fixed.Metadata()["x-meta"] != "a" {
		t.Fatalf("expect metadata x-meta=a, got %v", fixed.Metadata())
	}
	if data := getData(t, dst, "fix.jpg"); data != "data1234" {
		t.Fatalf("expect data unchanged, got %q", data)
	}

	// skipped: dst metadata stays as it was
	same := headOrFatal(t, dst, "same.txt")
	if same.Metadata()["k"] != "dst" {
		t.Fatalf("expect dst metadata untouched, got %v", same.Metadata())
	}

	// skipped: size mismatch, ContentType not fixed
	diff := headOrFatal(t, dst, "diff.bin")
	if diff.ContentType() != "application/octet-stream" {
		t.Fatalf("expect ContentType unchanged for size mismatch, got %q", diff.ContentType())
	}
	if data := getData(t, dst, "diff.bin"); data != "123" {
		t.Fatalf("expect dst data untouched, got %q", data)
	}

	// error branch: still missing on dst
	if _, err := dst.Head(ctx, "missing.txt"); err == nil {
		t.Fatal("expect missing.txt still absent on dst")
	}
}

func TestFixMetaOnlyDstWithoutMetadataPutter(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	src.put(t, "a.jpg", "abc", "image/jpeg", nil)

	// the built-in mem storage does not implement MetadataPutter
	dst, err := object.CreateStorage("mem", "fixmeta_dst", "", "", "")
	if err != nil {
		t.Fatalf("create mem storage: %v", err)
	}
	if err := dst.Put(ctx, "a.jpg", bytes.NewReader([]byte("abc"))); err != nil {
		t.Fatalf("put: %v", err)
	}

	if err := fixMetaOnly(src, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2}); err == nil {
		t.Fatal("expect error when destination does not support PutWithMeta")
	}
	if data := getData(t, dst, "a.jpg"); data != "abc" {
		t.Fatalf("expect dst data untouched, got %q", data)
	}
}

func TestFixMetaOnlyConcurrent(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")

	const n = 100
	for i := 0; i < n; i++ {
		idx := fmt.Sprintf("%03d", i)
		// to fix: same size, different ContentType
		src.put(t, "fix/"+idx, "data"+idx, "image/jpeg", map[string]string{"idx": idx})
		dst.put(t, "fix/"+idx, "data"+idx, "application/octet-stream", nil)
		// to skip: same ContentType
		src.put(t, "same/"+idx, "data"+idx, "text/plain", nil)
		dst.put(t, "same/"+idx, "data"+idx, "text/plain", map[string]string{"owner": "dst"})
		// to skip: size mismatch
		src.put(t, "diff/"+idx, "data"+idx, "image/png", nil)
		dst.put(t, "diff/"+idx, "x", "application/octet-stream", nil)
		// error: missing on dst
		src.put(t, "missing/"+idx, "data"+idx, "text/plain", nil)
	}

	if err := fixMetaOnly(src, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 16}); err != nil {
		t.Fatalf("fixMetaOnly: %v", err)
	}

	for i := 0; i < n; i++ {
		idx := fmt.Sprintf("%03d", i)
		fixed := headOrFatal(t, dst, "fix/"+idx)
		if fixed.ContentType() != "image/jpeg" || fixed.Metadata()["idx"] != idx {
			t.Fatalf("fix/%s not fixed: ct=%q meta=%v", idx, fixed.ContentType(), fixed.Metadata())
		}
		if data := getData(t, dst, "fix/"+idx); data != "data"+idx {
			t.Fatalf("fix/%s data changed: %q", idx, data)
		}
		same := headOrFatal(t, dst, "same/"+idx)
		if same.Metadata()["owner"] != "dst" {
			t.Fatalf("same/%s dst metadata touched: %v", idx, same.Metadata())
		}
		diff := headOrFatal(t, dst, "diff/"+idx)
		if diff.ContentType() != "application/octet-stream" {
			t.Fatalf("diff/%s unexpectedly fixed", idx)
		}
		if _, err := dst.Head(ctx, "missing/"+idx); err == nil {
			t.Fatalf("missing/%s unexpectedly created on dst", idx)
		}
	}
}

func TestFixMetaOnlyDryRun(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	src.put(t, "fix.jpg", "data", "image/jpeg", nil)
	dst.put(t, "fix.jpg", "data", "application/octet-stream", nil)

	if err := fixMetaOnly(src, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2, Dry: true}); err != nil {
		t.Fatalf("fixMetaOnly dry-run: %v", err)
	}
	// dry run must not touch the destination
	if o := headOrFatal(t, dst, "fix.jpg"); o.ContentType() != "application/octet-stream" {
		t.Fatalf("expect dst ContentType untouched on dry run, got %q", o.ContentType())
	}
}

func TestSyncFixMetaMode(t *testing.T) {
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")

	src.put(t, "exists.txt", "abc", "text/plain", nil)
	dst.put(t, "exists.txt", "abc", "application/octet-stream", nil)
	// present only on src: must NOT be copied in fix-meta mode
	src.put(t, "newfile.txt", "new", "text/plain", nil)

	if err := Sync(src, dst, &Config{FixMeta: true, Quiet: true, MaxSize: math.MaxInt64, Limit: -1}); err != nil {
		t.Fatalf("sync with fix-meta: %v", err)
	}

	fixed := headOrFatal(t, dst, "exists.txt")
	if fixed.ContentType() != "text/plain" {
		t.Fatalf("expect ContentType fixed to text/plain, got %q", fixed.ContentType())
	}
	if _, err := dst.Head(ctx, "newfile.txt"); err == nil {
		t.Fatal("fix-meta mode must not copy missing objects")
	}
}

// BenchmarkFixMetaOnly simulates 200 objects that all need fixing, with a 2ms
// RTT per request, to show the effect of concurrent workers.
func BenchmarkFixMetaOnly(b *testing.B) {
	for _, threads := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("threads=%d", threads), func(b *testing.B) {
			transformMeta = false
			src := newMetaMemStore("src")
			dst := newMetaMemStore("dst")
			const n = 200
			for i := 0; i < n; i++ {
				key := fmt.Sprintf("obj/%03d", i)
				if err := src.PutWithMeta(ctx, key, bytes.NewReader([]byte("data")), object.ObjectMeta{ContentType: "image/jpeg"}); err != nil {
					b.Fatalf("put src: %v", err)
				}
				if err := dst.PutWithMeta(ctx, key, bytes.NewReader([]byte("data")), object.ObjectMeta{ContentType: "application/octet-stream"}); err != nil {
					b.Fatalf("put dst: %v", err)
				}
			}
			src.latency = 2 * time.Millisecond
			dst.latency = 2 * time.Millisecond
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := fixMetaOnly(src, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: threads}); err != nil {
					b.Fatalf("fixMetaOnly: %v", err)
				}
			}
		})
	}
}

// mockFixMetaDbService implements sync_db.DbService and captures records in memory.
type mockFixMetaDbService struct {
	mu      sync.Mutex
	records []sync_db.ObjectRecord
	jobInfo sync_db.JobInfo
}

func (m *mockFixMetaDbService) StartJob(job sync_db.JobInfo) error { return nil }

func (m *mockFixMetaDbService) RecordObject(rec sync_db.ObjectRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, rec)
	return nil
}

func (m *mockFixMetaDbService) RecordObjects(recs []sync_db.ObjectRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, recs...)
	return nil
}

func (m *mockFixMetaDbService) EndJob(jobID string, job sync_db.JobInfo) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobInfo = job
	return nil
}

func (m *mockFixMetaDbService) Close() error { return nil }

// flakyHeadStore simulates transient throttling (429/503) errors on Head: the
// first failures[key] Head calls for each key fail, later ones succeed.
// headCalls counts all Head invocations (to assert NotFound is not retried).
type flakyHeadStore struct {
	*metaMemStore
	mu        sync.Mutex
	failures  map[string]int
	headCalls map[string]int
}

func newFlakyHeadStore(m *metaMemStore) *flakyHeadStore {
	return &flakyHeadStore{
		metaMemStore: m,
		failures:     make(map[string]int),
		headCalls:    make(map[string]int),
	}
}

func (f *flakyHeadStore) Head(ctx context.Context, key string) (object.Object, error) {
	f.mu.Lock()
	f.headCalls[key]++
	if n := f.failures[key]; n > 0 {
		f.failures[key] = n - 1
		f.mu.Unlock()
		return nil, fmt.Errorf("429 SlowDown: reduce your request rate")
	}
	f.mu.Unlock()
	return f.metaMemStore.Head(ctx, key)
}

func (f *flakyHeadStore) headCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.headCalls[key]
}

func TestHeadWithRetry(t *testing.T) {
	dst := newMetaMemStore("dst")
	dst.put(t, "exists.txt", "abc", "text/plain", nil)
	flaky := newFlakyHeadStore(dst)

	// not-found is definitive: reported as notExists with a single Head call
	obj, notExists, err := headWithRetry(flaky, "missing.txt")
	if err != nil || !notExists || obj != nil {
		t.Fatalf("expect notExists, got obj=%v notExists=%v err=%v", obj, notExists, err)
	}
	if n := flaky.headCount("missing.txt"); n != 1 {
		t.Fatalf("expect NotFound not retried (1 head call), got %d", n)
	}

	// transient throttling recovers on the second attempt
	flaky.failures["exists.txt"] = 1
	obj, notExists, err = headWithRetry(flaky, "exists.txt")
	if err != nil || notExists || obj == nil {
		t.Fatalf("expect recovery after 429, got obj=%v notExists=%v err=%v", obj, notExists, err)
	}
	if n := flaky.headCount("exists.txt"); n != 2 {
		t.Fatalf("expect 2 head calls after one 429, got %d", n)
	}
}

func TestFixMetaHeadThrottleRecovers(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	src.put(t, "fix.jpg", "data", "image/jpeg", nil)
	dst.put(t, "fix.jpg", "data", "application/octet-stream", nil)

	// the first dst Head hits a 429; the retry must see the object and fix it
	dstFlaky := newFlakyHeadStore(dst)
	dstFlaky.failures["fix.jpg"] = 1

	if err := fixMetaOnly(src, dstFlaky, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2}); err != nil {
		t.Fatalf("fixMetaOnly: %v", err)
	}
	if fixed := headOrFatal(t, dst, "fix.jpg"); fixed.ContentType() != "image/jpeg" {
		t.Fatalf("expect ContentType fixed after transient 429, got %q", fixed.ContentType())
	}
}

// TestFixMetaSrcHeadThrottleRecovers: a transient 429 on the source Head must
// be retried, and the fix must apply the real source metadata.
func TestFixMetaSrcHeadThrottleRecovers(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	src.put(t, "fix.jpg", "data", "image/jpeg", map[string]string{"x-meta": "a"})
	dst.put(t, "fix.jpg", "data", "application/octet-stream", nil)
	srcFlaky := newFlakyHeadStore(src)
	srcFlaky.failures["fix.jpg"] = 1

	if err := fixMetaOnly(srcFlaky, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2}); err != nil {
		t.Fatalf("fixMetaOnly: %v", err)
	}
	if fixed := headOrFatal(t, dst, "fix.jpg"); fixed.ContentType() != "image/jpeg" || fixed.Metadata()["x-meta"] != "a" {
		t.Fatalf("expect src metadata applied after transient 429, got ct=%q meta=%v", fixed.ContentType(), fixed.Metadata())
	}
}

// deniedHeadStore fails every Head with a non-retryable permission error, so
// headWithRetry gives up without backoff.
type deniedHeadStore struct{ *metaMemStore }

func (d *deniedHeadStore) Head(ctx context.Context, key string) (object.Object, error) {
	return nil, fmt.Errorf("head %s: %w", key, syscall.EACCES)
}

// vanishedSrcStore lists key as if it existed, but Head reports it gone
// (deleted between listing and processing).
type vanishedSrcStore struct {
	*metaMemStore
	key string
}

func (v *vanishedSrcStore) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan object.Object, error) {
	ch := make(chan object.Object, 1)
	ch <- &metaTestObj{key: v.key, size: 4, mtime: time.Now()}
	close(ch)
	return ch, nil
}

// TestFixMetaSrcUnreadableDoesNotOverwrite: when the source metadata cannot be
// read, the object must be reported failed and the destination left untouched
// (a re-put with a zero ObjectMeta would strip dst's user metadata).
func TestFixMetaSrcUnreadableDoesNotOverwrite(t *testing.T) {
	transformMeta = false
	for _, tc := range []struct {
		name  string
		inSrc bool // whether the object still exists on the source after listing
		wrap  func(*metaMemStore) object.ObjectStorage
	}{
		{"permission denied", true, func(m *metaMemStore) object.ObjectStorage { return &deniedHeadStore{m} }},
		{"removed after listing", false, func(m *metaMemStore) object.ObjectStorage {
			return &vanishedSrcStore{metaMemStore: m, key: "fix.jpg"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newMetaMemStore("src")
			dst := newMetaMemStore("dst")
			if tc.inSrc {
				src.put(t, "fix.jpg", "data", "image/jpeg", nil)
			}
			dst.put(t, "fix.jpg", "data", "application/octet-stream", map[string]string{"legacy": "keep-me"})
			mock := &mockFixMetaDbService{}
			syncDbService = sync_db.NewAsyncDbService(mock)
			syncDbJobID = "test-fix-meta-src-unreadable"
			t.Cleanup(func() {
				syncDbService = nil
				syncDbJobID = ""
			})

			if err := fixMetaOnly(tc.wrap(src), dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2}); err == nil {
				t.Fatal("expect error when source metadata cannot be read")
			}
			if got := headOrFatal(t, dst, "fix.jpg"); got.ContentType() != "application/octet-stream" || got.Metadata()["legacy"] != "keep-me" {
				t.Fatalf("expect dst untouched, got ct=%q meta=%v", got.ContentType(), got.Metadata())
			}
			if len(mock.records) != 1 || mock.records[0].Status != sync_db.StatusFailed {
				t.Fatalf("expect one failed record, got %+v", mock.records)
			}
			if mock.jobInfo.Status != sync_db.JobFailed {
				t.Fatalf("expect job failed, got %q", mock.jobInfo.Status)
			}
		})
	}
}

// TestFixMetaSrcWithoutMetadata: a source that exposes no Content-Type
// (file://) must not be "fixed" by replacing the destination metadata with a
// guessed Content-Type.
func TestFixMetaSrcWithoutMetadata(t *testing.T) {
	transformMeta = false
	root := "/tmp/fixmeta_nometa/"
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	src, err := object.CreateStorage("file", root, "", "", "")
	if err != nil {
		t.Fatalf("create file storage: %v", err)
	}
	if err := src.Put(ctx, "fix.jpg", bytes.NewReader([]byte("data"))); err != nil {
		t.Fatalf("put: %v", err)
	}
	dst := newMetaMemStore("dst")
	dst.put(t, "fix.jpg", "data", "image/jpeg", map[string]string{"legacy": "keep-me"})

	if err := fixMetaOnly(src, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2}); err == nil {
		t.Fatal("expect error when the source exposes no Content-Type")
	}
	if got := headOrFatal(t, dst, "fix.jpg"); got.ContentType() != "image/jpeg" || got.Metadata()["legacy"] != "keep-me" {
		t.Fatalf("expect dst untouched, got ct=%q meta=%v", got.ContentType(), got.Metadata())
	}
}

// TestFixMetaOnlyLimit: --limit caps the number of processed objects.
func TestFixMetaOnlyLimit(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	keys := []string{"a", "b", "c", "d", "e"}
	for _, k := range keys {
		src.put(t, k, "data", "image/jpeg", nil)
		dst.put(t, k, "data", "application/octet-stream", nil)
	}
	mock := &mockFixMetaDbService{}
	syncDbService = sync_db.NewAsyncDbService(mock)
	syncDbJobID = "test-fix-meta-limit"
	t.Cleanup(func() {
		syncDbService = nil
		syncDbJobID = ""
	})

	cfg := &Config{MaxSize: math.MaxInt64, Threads: 1, Limit: 2}
	if err := fixMetaOnly(src, dst, cfg); err != nil {
		t.Fatalf("fixMetaOnly: %v", err)
	}
	if len(mock.records) != 2 {
		t.Fatalf("expect 2 records with --limit=2, got %d", len(mock.records))
	}
	fixed := 0
	for _, k := range keys {
		if o := headOrFatal(t, dst, k); o.ContentType() == "image/jpeg" {
			fixed++
		}
	}
	if fixed != 2 {
		t.Fatalf("expect exactly 2 objects fixed, got %d", fixed)
	}
}

// TestFixMetaOnlyMaxFailure: --max-failure aborts the run after N failures
// instead of grinding through the whole source.
func TestFixMetaOnlyMaxFailure(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		src.put(t, k, "data", "image/jpeg", nil)
		dst.put(t, k, "data", "application/octet-stream", nil)
	}
	mock := &mockFixMetaDbService{}
	syncDbService = sync_db.NewAsyncDbService(mock)
	syncDbJobID = "test-fix-meta-max-failure"
	t.Cleanup(func() {
		syncDbService = nil
		syncDbJobID = ""
	})

	cfg := &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 1, MaxFailure: 2}
	err := fixMetaOnly(src, &errPutStore{metaMemStore: dst}, cfg)
	if err == nil || !strings.Contains(err.Error(), "max-failure") {
		t.Fatalf("expect max-failure abort error, got %v", err)
	}
	if len(mock.records) != 2 {
		t.Fatalf("expect exactly 2 failed records before abort, got %d", len(mock.records))
	}
	if mock.jobInfo.Status != sync_db.JobFailed {
		t.Fatalf("expect job failed, got %q", mock.jobInfo.Status)
	}
}

// TestFixMetaOnlyFilter: include/exclude rules are applied like in the normal
// pipeline; excluded objects are neither processed nor recorded.
func TestFixMetaOnlyFilter(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	src.put(t, "keep/a.jpg", "data", "image/jpeg", nil)
	dst.put(t, "keep/a.jpg", "data", "application/octet-stream", nil)
	src.put(t, "skip/b.jpg", "data", "image/jpeg", nil)
	dst.put(t, "skip/b.jpg", "data", "application/octet-stream", nil)

	cfg := &Config{
		MaxSize: math.MaxInt64,
		Limit:   -1,
		Threads: 2,
		rules:   []rule{parseRule("-exclude", "skip/*")},
	}
	if err := fixMetaOnly(src, dst, cfg); err != nil {
		t.Fatalf("fixMetaOnly: %v", err)
	}
	if o := headOrFatal(t, dst, "keep/a.jpg"); o.ContentType() != "image/jpeg" {
		t.Fatalf("expect keep/a.jpg fixed, got %q", o.ContentType())
	}
	if o := headOrFatal(t, dst, "skip/b.jpg"); o.ContentType() != "application/octet-stream" {
		t.Fatalf("expect skip/b.jpg untouched, got %q", o.ContentType())
	}
}

// failingListStore simulates a source whose listing fails after the first page:
// ListAll reports ErrNotSUP so listAll falls back to paginated List, and the
// second List call fails (listAll then sends a nil sentinel and closes).
type failingListStore struct {
	*metaMemStore
	listCalls int
}

func (f *failingListStore) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan object.Object, error) {
	return nil, utils.ErrNotSUP
}

func (f *failingListStore) List(ctx context.Context, prefix, startAfter, token, delimiter string, limit int64, followLink bool) ([]object.Object, bool, string, error) {
	f.listCalls++
	if f.listCalls == 1 {
		return []object.Object{
			&metaTestObj{key: "a/one.dat", size: 3, mtime: time.Now()},
			&metaTestObj{key: "a/two.dat", size: 3, mtime: time.Now()},
		}, true, "", nil
	}
	return nil, false, "", fmt.Errorf("simulated list failure")
}

func TestFixMetaOnlyListFailure(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	// first-page objects: same size, different ContentType -> fixable
	src.put(t, "a/one.dat", "aaa", "image/jpeg", nil)
	dst.put(t, "a/one.dat", "aaa", "application/octet-stream", nil)
	src.put(t, "a/two.dat", "aaa", "image/jpeg", nil)
	dst.put(t, "a/two.dat", "aaa", "application/octet-stream", nil)

	mock := &mockFixMetaDbService{}
	syncDbService = sync_db.NewAsyncDbService(mock)
	syncDbJobID = "test-fix-meta-list-fail"
	defer func() {
		syncDbService = nil
		syncDbJobID = ""
	}()

	failing := &failingListStore{metaMemStore: src}
	if err := fixMetaOnly(failing, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2}); err == nil {
		t.Fatal("expect error when source listing fails mid-way")
	} else if !strings.Contains(err.Error(), "listing source failed") {
		t.Fatalf("unexpected error: %v", err)
	}

	// first-page objects were still processed before the failure
	if fixed := headOrFatal(t, dst, "a/one.dat"); fixed.ContentType() != "image/jpeg" {
		t.Fatalf("expect first-page object still fixed, got %q", fixed.ContentType())
	}
	if job := mock.jobInfo; job.Status != sync_db.JobFailed {
		t.Fatalf("expect job failed after listing failure, got %q", job.Status)
	}
}

func TestFixMetaOnlyRecordsToDb(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")

	src.put(t, "fix/a", "data", "image/jpeg", nil)
	dst.put(t, "fix/a", "data", "application/octet-stream", nil)
	src.put(t, "same/b", "data", "text/plain", nil)
	dst.put(t, "same/b", "data", "text/plain", nil)
	src.put(t, "diff/c", "data", "image/png", nil)
	dst.put(t, "diff/c", "x", "application/octet-stream", nil)
	src.put(t, "missing/d", "data", "text/plain", nil)

	mock := &mockFixMetaDbService{}
	syncDbService = sync_db.NewAsyncDbService(mock)
	syncDbJobID = "test-fix-meta-job"
	defer func() {
		syncDbService = nil
		syncDbJobID = ""
	}()

	if err := fixMetaOnly(src, dst, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 4}); err != nil {
		t.Fatalf("fixMetaOnly: %v", err)
	}

	// fixMetaOnly closes the async service before returning, so records are flushed.
	mock.mu.Lock()
	defer mock.mu.Unlock()
	if len(mock.records) != 4 {
		t.Fatalf("expect 4 records, got %d", len(mock.records))
	}
	got := make(map[string]sync_db.ObjectRecord, len(mock.records))
	for _, r := range mock.records {
		if r.JobID != "test-fix-meta-job" {
			t.Fatalf("record %s: expect job id test-fix-meta-job, got %q", r.SourceKey, r.JobID)
		}
		got[r.SourceKey] = r
	}
	if got["fix/a"].Status != sync_db.StatusMetaFixed {
		t.Fatalf("fix/a: expect meta_fixed, got %q", got["fix/a"].Status)
	}
	if got["same/b"].Status != sync_db.StatusMatches {
		t.Fatalf("same/b: expect matches, got %q", got["same/b"].Status)
	}
	if diff := got["diff/c"]; diff.Status != sync_db.StatusDiffers || diff.ErrorMsg == "" {
		t.Fatalf("diff/c: expect differs with error msg, got %q %q", diff.Status, diff.ErrorMsg)
	}
	if miss := got["missing/d"]; miss.Status != sync_db.StatusMissing || miss.ErrorMsg == "" {
		t.Fatalf("missing/d: expect missing with error msg, got %q %q", miss.Status, miss.ErrorMsg)
	}
	job := mock.jobInfo
	// missing/d is a scan-like outcome, not a failure (consistent with
	// scanOnly's EndJob mapping): it lands in DeletedObjects and the job
	// still completes.
	if job.TotalObjects != 4 || job.CopiedObjects != 1 || job.SkippedObjects != 2 || job.FailedObjects != 0 || job.DeletedObjects != 1 {
		t.Fatalf("unexpected job summary: %+v", job)
	}
	if job.Status != sync_db.JobCompleted {
		t.Fatalf("expect job completed, got %q", job.Status)
	}
}

// errPutStore simulates a destination whose Put always fails.
type errPutStore struct {
	*metaMemStore
}

func (e *errPutStore) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) error {
	// EACCES is non-retryable in shouldRetry, so copyData's try(3) gives up
	// without backoff and tests stay fast.
	return fmt.Errorf("simulated put failure: %w", syscall.EACCES)
}

func (e *errPutStore) PutWithMeta(ctx context.Context, key string, in io.Reader, meta object.ObjectMeta, getters ...object.AttrGetter) error {
	return fmt.Errorf("simulated put failure: %w", syscall.EACCES)
}

// TestFixMetaOnlyHardFailure: Get/Put failures must fail the command and the
// DB job (unlike missing-on-destination, which is informational).
func TestFixMetaOnlyHardFailure(t *testing.T) {
	transformMeta = false
	src := newMetaMemStore("src")
	dst := newMetaMemStore("dst")
	src.put(t, "fix.jpg", "data", "image/jpeg", nil)
	dst.put(t, "fix.jpg", "data", "application/octet-stream", nil)

	mock := &mockFixMetaDbService{}
	syncDbService = sync_db.NewAsyncDbService(mock)
	syncDbJobID = "test-fix-meta-hard-fail"
	defer func() {
		syncDbService = nil
		syncDbJobID = ""
	}()

	if err := fixMetaOnly(src, &errPutStore{metaMemStore: dst}, &Config{MaxSize: math.MaxInt64, Limit: -1, Threads: 2}); err == nil {
		t.Fatal("expect error when Put fails")
	} else if !strings.Contains(err.Error(), "failed to handle") {
		t.Fatalf("unexpected error: %v", err)
	}
	// destination untouched
	if got := getData(t, dst, "fix.jpg"); got != "data" {
		t.Fatalf("expect dst untouched, got %q", got)
	}
	if job := mock.jobInfo; job.Status != sync_db.JobFailed {
		t.Fatalf("expect job failed on hard failure, got %q", job.Status)
	}
}
