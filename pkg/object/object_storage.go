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

package object

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/juicedata/juicefs/pkg/utils"
)

var ctx = context.Background()
var logger = utils.GetLogger("juicefs")

var UserAgent = "JuiceFS"

type MtimeChanger interface {
	Chtimes(path string, mtime time.Time) error
}

type SupportSymlink interface {
	// Symlink create a symbolic link
	Symlink(oldName, newName string) error
	// Readlink read a symbolic link
	Readlink(name string) (string, error)
}

type File interface {
	Object
	Owner() string
	Group() string
	Mode() os.FileMode
}

type onlyWriter struct {
	io.Writer
}

type file struct {
	obj
	owner     string
	group     string
	mode      os.FileMode
	isSymlink bool
}

func (f *file) Owner() string     { return f.owner }
func (f *file) Group() string     { return f.group }
func (f *file) Mode() os.FileMode { return f.mode }
func (f *file) IsSymlink() bool   { return f.isSymlink }

func MarshalObject(o Object) map[string]interface{} {
	m := make(map[string]interface{})
	m["key"] = o.Key()
	m["size"] = o.Size()
	m["mtime"] = strconv.FormatInt(o.Mtime().UnixNano(), 10)
	m["isdir"] = o.IsDir()
	if f, ok := o.(File); ok {
		m["mode"] = f.Mode()
		m["owner"] = f.Owner()
		m["group"] = f.Group()
		m["isSymlink"] = f.IsSymlink()
	}
	return m
}

func UnmarshalObject(m map[string]interface{}) Object {
	key, ok := m["key"].(string)
	if !ok || key == "" {
		return nil
	}
	mtimeStr, ok := m["mtime"].(string)
	if !ok {
		return nil
	}
	mtimeInt64, err := strconv.ParseInt(mtimeStr, 10, 64)
	if err != nil {
		return nil
	}
	var size int64
	switch v := m["size"].(type) {
	case float64:
		size = int64(v)
	case int64:
		size = v
	case int:
		size = int64(v)
	case string:
		size, err = strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil
		}
	default:
		return nil
	}
	isDir, _ := m["isdir"].(bool)
	o := obj{
		key:   key,
		size:  size,
		mtime: time.Unix(0, mtimeInt64),
		isDir: isDir,
	}
	if modeRaw, ok := m["mode"]; ok {
		var mode os.FileMode
		switch v := modeRaw.(type) {
		case float64:
			mode = os.FileMode(v)
		case int64:
			mode = os.FileMode(v)
		case int:
			mode = os.FileMode(v)
		default:
			return nil
		}
		owner, _ := m["owner"].(string)
		group, _ := m["group"].(string)
		isSymlink, _ := m["isSymlink"].(bool)
		f := file{o, owner, group, mode, isSymlink}
		return &f
	}
	return &o
}

type FileSystem interface {
	MtimeChanger
	Chmod(path string, mode os.FileMode) error
	Chown(path string, owner, group string) error
}

var notSupported = utils.ErrNotSUP

type DefaultObjectStorage struct{}

func (s DefaultObjectStorage) Create(ctx context.Context) error {
	return nil
}

func (s DefaultObjectStorage) Limits() Limits {
	return Limits{IsSupportMultipartUpload: false, IsSupportUploadPartCopy: false}
}

func (s DefaultObjectStorage) Head(ctx context.Context, key string) (Object, error) {
	return nil, notSupported
}

func (s DefaultObjectStorage) Copy(ctx context.Context, dst, src string) error {
	return notSupported
}

func (s DefaultObjectStorage) CreateMultipartUpload(ctx context.Context, key string) (*MultipartUpload, error) {
	return nil, notSupported
}

func (s DefaultObjectStorage) UploadPart(ctx context.Context, key string, uploadID string, num int, body []byte) (*Part, error) {
	return nil, notSupported
}

func (s DefaultObjectStorage) UploadPartCopy(ctx context.Context, key string, uploadID string, num int, srcKey string, off, size int64) (*Part, error) {
	return nil, notSupported
}

func (s DefaultObjectStorage) AbortUpload(ctx context.Context, key string, uploadID string) {}

func (s DefaultObjectStorage) CompleteUpload(ctx context.Context, key string, uploadID string, parts []*Part) error {
	return notSupported
}

func (s DefaultObjectStorage) ListUploads(ctx context.Context, marker string) ([]*PendingPart, string, error) {
	return nil, "", nil
}

func (s DefaultObjectStorage) List(ctx context.Context, prefix, start, token, delimiter string, limit int64, followLink bool) ([]Object, bool, string, error) {
	return nil, false, "", notSupported
}

func (s DefaultObjectStorage) ListAll(ctx context.Context, prefix, marker string, followLink bool) (<-chan Object, error) {
	return nil, notSupported
}

func (s DefaultObjectStorage) Restore(ctx context.Context, key string, days int32) error {
	return notSupported
}

type Creator func(bucket, accessKey, secretKey, token string) (ObjectStorage, error)

var storages = make(map[string]Creator)

func Register(name string, register Creator) {
	storages[name] = register
}

func CreateStorage(name, endpoint, accessKey, secretKey, token string) (ObjectStorage, error) {
	f, ok := storages[name]
	if ok {
		logger.Debugf("Creating %s storage at endpoint %s", name, endpoint)
		return f(endpoint, accessKey, secretKey, token)
	}
	return nil, fmt.Errorf("invalid storage: %s", name)
}

var bufPool = sync.Pool{
	New: func() interface{} {
		// Default io.Copy uses 32KB buffer, here we choose a larger one (1MiB io-size increases throughput by ~20%)
		buf := make([]byte, 1<<20)
		return &buf
	},
}

type listThread struct {
	sync.Mutex
	cond      *utils.Cond
	ready     bool
	err       error
	entries   []Object
	nextToken string
	hasMore   bool
}

func (l *listThread) reset() {
	l.err = nil
	l.entries = nil
	l.nextToken = ""
	l.hasMore = false
}

// forwardListAll copies objects from in to out. It stops when in closes or ctx
// is canceled. On cancellation out is closed immediately and any remaining
// values are drained from in, so a producer that does not select on ctx itself
// is not left blocked on a send forever.
func forwardListAll(ctx context.Context, in <-chan Object, out chan Object, transform func(Object) Object) {
	closed := false
	closeOut := func() {
		if !closed {
			closed = true
			close(out)
		}
	}
	defer closeOut()
	for {
		select {
		case o, ok := <-in:
			if !ok {
				return
			}
			if transform != nil {
				o = transform(o)
			}
			select {
			case out <- o:
			case <-ctx.Done():
				closeOut()
				for range in {
				}
				return
			}
		case <-ctx.Done():
			closeOut()
			for range in {
			}
			return
		}
	}
}

// sendListObject sends obj to out unless ctx is canceled first.
func sendListObject(ctx context.Context, out chan<- Object, obj Object) bool {
	select {
	case out <- obj:
		return true
	case <-ctx.Done():
		return false
	}
}

func ListAllWithDelimiter(ctx context.Context, store ObjectStorage, prefix, start, end string, followLink bool) (<-chan Object, error) {
	marker := start
	if start != "" && strings.HasPrefix(start, prefix) {
		remaining := start[len(prefix):]
		if idx := strings.Index(remaining, "/"); idx >= 0 {
			marker = prefix + remaining[:idx]
		}
	}
	entries, _, _, err := store.List(ctx, prefix, marker, "", "/", 1e9, followLink)
	if err != nil {
		logger.Errorf("list %s: %s", prefix, err)
		return nil, err
	}

	listed := make(chan Object, 10240)
	var walk func(string, []Object) error
	walk = func(prefix string, entries []Object) error {
		var concurrent = 10
		var err error
		var errFlag atomic.Bool // 与 err 配套，供 worker goroutine 无锁检查
		threads := make([]listThread, concurrent)
		// Any return from walk (normal completion, --end, context cancellation
		// or a listing error) must wake and stop every worker started for this
		// frame. Otherwise workers waiting on t.ready for directories that the
		// consumer never reaches would stay blocked forever.
		defer func() {
			errFlag.Store(true)
			for c := 0; c < concurrent; c++ {
				t := &threads[c]
				t.Lock()
				t.cond.Signal()
				t.Unlock()
			}
		}()
		for c := 0; c < concurrent; c++ {
			t := &threads[c]
			t.cond = utils.NewCond(t)
			go func(c int) {
				for i := c; i < len(entries); i += concurrent {
					key := entries[i].Key()
					if end != "" && key > end {
						break
					}
					if key < start && !strings.HasPrefix(start, key) {
						continue
					}
					if !entries[i].IsDir() || key == prefix {
						continue
					}
					t.entries, t.hasMore, t.nextToken, t.err = store.List(ctx, key, "\x00", t.nextToken, "/", 1000, followLink) // exclude itself
					t.Lock()
					t.ready = true
					t.cond.Signal()
					for t.ready {
						if errFlag.Load() {
							t.Unlock()
							return
						}
						// Keep the timeout short: the consumer may return via
						// --end/context cancellation, and a signal racing with the
						// waiter must not leave this goroutine asleep for a second.
						t.cond.WaitWithTimeout(time.Millisecond * 10)
					}
					t.Unlock()
				}
			}(c)
		}

		for i, e := range entries {
			key := e.Key()
			if end != "" && key > end {
				return nil
			}
			if key >= start {
				select {
				case listed <- e:
				case <-ctx.Done():
					return ctx.Err()
				}
			} else if !strings.HasPrefix(start, key) {
				continue
			}
			if !e.IsDir() || key == prefix {
				continue
			}

			t := &threads[i%concurrent]
			t.Lock()
			for !t.ready {
				if ctx.Err() != nil {
					t.Unlock()
					return ctx.Err()
				}
				t.cond.WaitWithTimeout(time.Millisecond * 10)
			}
			if t.err != nil {
				err = t.err
				errFlag.Store(true)
				t.Unlock()
				return err
			}
			for t.hasMore {
				var more []Object
				startAfter := t.entries[len(t.entries)-1].Key()
				more, t.hasMore, t.nextToken, t.err = store.List(ctx, key, startAfter, t.nextToken, "/", 1e9, followLink)
				if t.err != nil {
					err = t.err
					errFlag.Store(true)
					t.Unlock()
					return err
				}
				t.entries = append(t.entries, more...)
			}
			t.ready = false
			t.cond.Signal()
			children := t.entries
			t.reset()
			t.Unlock()

			err = walk(key, children)
			if err != nil {
				errFlag.Store(true)
				return err
			}
		}
		return nil
	}

	go func() {
		defer close(listed)
		err := walk(prefix, entries)
		if err != nil {
			select {
			case listed <- nil:
			case <-ctx.Done():
			}
		}
	}()
	return listed, nil
}

func generateListResult(objs []Object, limit int64) ([]Object, bool, string, error) {
	var nextMarker string
	if len(objs) > 0 {
		nextMarker = objs[len(objs)-1].Key()
	}
	return objs, len(objs) == int(limit), nextMarker, nil
}

func decodeKey(value string, typ *string) (string, error) {
	if typ != nil && *typ == "url" {
		return url.QueryUnescape(value)
	}
	return value, nil
}

func TmpFilePath(parent, name string) string {
	return filepath.Join(filepath.Dir(parent), ".jfs."+name+".tmp."+strconv.Itoa(rand.Int()))
}

type TierKey struct{}

const DefaultRestoreDays = 3

type SupportTier interface {
	SetTier(init Tiers) error
	GetStorageClass(ctx context.Context) string
}

type tierStorage struct {
	tiers map[uint8]Tier
}

func (b *tierStorage) GetStorageClass(ctx context.Context) string {
	sc := b.tiers[0].Sc
	if id, ok := ctx.Value(TierKey{}).(uint8); ok {
		if t, ok := b.tiers[id]; ok {
			sc = t.Sc
		} else {
			logger.Warnf("invalid tier id: %d", id)
		}
	}
	return sc
}

func (b *tierStorage) SetTier(init Tiers) error {
	if init == nil {
		init = NewTiers("")
	}
	b.tiers = init
	return nil
}

type Tier struct {
	ID uint8  `json:"ID"`
	Sc string `json:"StorageClass"`
}
type Tiers map[uint8]Tier

func (t Tiers) GetID(sc string) (uint8, bool) {
	for k, v := range t {
		if v.Sc == sc {
			return k, true
		}
	}
	return 0, false
}

func (t Tiers) GetSc(id uint8) (string, bool) {
	tInfo, ok := t[id]
	return tInfo.Sc, ok
}

func NewTiers(defaultSc string) Tiers {
	t := make(Tiers)
	t[0] = Tier{
		ID: 0,
		Sc: defaultSc,
	}
	return t
}

func getOrDefaultScValue(v, defaultValue string) string {
	if v == "" {
		return defaultValue
	}
	return v
}

func stringPtrMapToStringMap(m map[string]*string) map[string]string {
	if m == nil {
		return nil
	}
	r := make(map[string]string, len(m))
	for k, v := range m {
		if v != nil {
			r[k] = *v
		}
	}
	return r
}

func stringMapToStringPtrMap(m map[string]string) map[string]*string {
	if m == nil {
		return nil
	}
	r := make(map[string]*string, len(m))
	for k, v := range m {
		vc := v
		r[k] = &vc
	}
	return r
}
