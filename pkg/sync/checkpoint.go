/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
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
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/object"
	sync_db "github.com/juicedata/juicefs/pkg/sync/db"
)

const (
	checkpointPrefix = ".juicefs-sync-checkpoint"
)

// PrefixState maintains the state for a specific prefix
type PrefixState struct {
	sync.RWMutex
	ListDone      bool                     `json:"list_done"`
	LastListedKey string                   `json:"last_listed_key"`
	ListDepth     int                      `json:"list_depth"`
	PendingKeys   map[string]object.Object `json:"-"`
	FailedKeys    map[string]object.Object `json:"-"`
	isNew         bool                     `json:"-"` // not persisted; true if created during current run
}

type prefixStateJSON struct {
	ListDone      bool                              `json:"list_done"`
	LastListedKey string                            `json:"last_listed_key"`
	ListDepth     int                               `json:"list_depth"`
	PendingKeys   map[string]map[string]interface{} `json:"pending_keys"`
	FailedKeys    map[string]map[string]interface{} `json:"failed_keys"`
}

func (s *PrefixState) MarshalJSON() ([]byte, error) {
	j := prefixStateJSON{
		ListDone:      s.ListDone,
		LastListedKey: s.LastListedKey,
		ListDepth:     s.ListDepth,
		PendingKeys:   make(map[string]map[string]interface{}, len(s.PendingKeys)),
		FailedKeys:    make(map[string]map[string]interface{}, len(s.FailedKeys)),
	}
	for k, obj := range s.PendingKeys {
		j.PendingKeys[k] = marshalCheckpointObject(obj)
	}
	for k, obj := range s.FailedKeys {
		j.FailedKeys[k] = marshalCheckpointObject(obj)
	}
	return json.Marshal(j)
}

func (s *PrefixState) UnmarshalJSON(data []byte) error {
	var j prefixStateJSON
	if err := json.Unmarshal(data, &j); err != nil {
		return err
	}
	s.ListDone = j.ListDone
	s.LastListedKey = j.LastListedKey
	s.ListDepth = j.ListDepth
	s.PendingKeys = make(map[string]object.Object, len(j.PendingKeys))
	for k, m := range j.PendingKeys {
		if obj := unmarshalCheckpointObject(m); obj != nil {
			s.PendingKeys[k] = obj
		}
	}
	s.FailedKeys = make(map[string]object.Object, len(j.FailedKeys))
	for k, m := range j.FailedKeys {
		if obj := unmarshalCheckpointObject(m); obj != nil {
			s.FailedKeys[k] = obj
		}
	}
	return nil
}

// CheckpointStats stores cumulative statistics
type CheckpointStats struct {
	Copied       int64 `json:"copied"`
	CopiedBytes  int64 `json:"copied_bytes"`
	Checked      int64 `json:"checked"`
	CheckedBytes int64 `json:"checked_bytes"`
	Deleted      int64 `json:"deleted"`
	Skipped      int64 `json:"skipped"`
	SkippedBytes int64 `json:"skipped_bytes"`
	Failed       int64 `json:"failed"`
	Handled      int64 `json:"handled"`
}

type multipartUploadState struct {
	Upload    object.MultipartUpload `json:"upload"`
	Size      int64                  `json:"size"`
	Mtime     time.Time              `json:"mtime"`
	Parts     map[int]object.Part    `json:"parts"`
	Checksums map[int]uint32         `json:"checksums,omitempty"`
}

type multipartUploads interface {
	FindMultipartUpload(key string, size int64, mtime time.Time) *object.MultipartUpload
	PutMultipartCheckpoint(key string, state *multipartUploadState)
	EnsureMultipartUploadState(key string, size int64, mtime time.Time, partSize int64, upload *object.MultipartUpload) *multipartUploadState
	MarkMultipartPart(key string, state *multipartUploadState, part *object.Part, chksum uint32, calChksum bool)
	GetMultipartPart(state *multipartUploadState, num int, calChksum bool) (*object.Part, uint32, bool)
	FinishMultipartUpload(key string)
}

// Checkpoint represents the complete checkpoint state
type Checkpoint struct {
	sync.RWMutex
	PrefixState      map[string]*PrefixState          `json:"prefix_state"`
	MultipartUploads map[string]*multipartUploadState `json:"multipart_uploads,omitempty"`
	Config           *Config                          `json:"config"`
	Stats            CheckpointStats                  `json:"stats"`
	SrcDelayDel      []string                         `json:"src_delay_del,omitempty"`
	DstDelayDel      []string                         `json:"dst_delay_del,omitempty"`
	// UnresolvedKeys 保存上次运行以 src_updated / dst_missing 结束、但尚未被解决
	// 的对象 key。checkpoint 续跑时这些 key 会被重新送进 produce 重新判定，
	// 不能只靠恢复计数器（会过期）或直接跳过（会让告警消失）。
	UnresolvedKeys map[string]struct{} `json:"unresolved_keys,omitempty"`
	UpdatedAt      time.Time           `json:"updated_at"`
}

// CheckpointManager manages checkpoint persistence
type CheckpointManager struct {
	saveMu sync.Mutex
	*multipartUploadStore
	dst              object.ObjectStorage
	checkpoint       *Checkpoint
	checkpointKey    string
	localPath        string // 非空时 checkpoint 存本地文件（单机模式），不再写目标桶
	stopChan         chan struct{}
	stopOnce         sync.Once
	periodicDone     chan struct{}
	keyPrefix        sync.Map               // key -> prefix mapping for fast lookup
	statsUpdater     func(*CheckpointStats) // callback to update stats before save
	restoredPrefixes sync.Map               // for dedup: prefixes already restored
}

func newCheckpoint(config *Config) *Checkpoint {
	return &Checkpoint{
		PrefixState:      make(map[string]*PrefixState),
		MultipartUploads: make(map[string]*multipartUploadState),
		UnresolvedKeys:   make(map[string]struct{}),
		Config:           config,
		UpdatedAt:        time.Now(),
	}
}

// NewCheckpointManager creates a new checkpoint manager
func NewCheckpointManager(src, dst object.ObjectStorage, config *Config) *CheckpointManager {
	if config != nil && config.FilesFrom != "" {
		// 仅比较 --files-from 路径不够：同一路径的列表内容在续跑前被改过时，
		// checkpoint 的 pending 集合会对应到完全不同的文件集合。把列表内容摘要
		// 也纳入配置（validate 时同样参与比较），内容变了就从头开始。
		if data, err := os.ReadFile(config.FilesFrom); err == nil {
			sum := md5.Sum(data)
			config.FilesFromDigest = fmt.Sprintf("%x", sum)
		} else {
			logger.Warnf("Failed to read --files-from %q for checkpoint config hash: %v", config.FilesFrom, err)
			config.FilesFromDigest = ""
		}
	}
	checkpoint := newCheckpoint(config)
	key := generateCheckpointKey(src.String(), dst.String(), config)
	var localPath string
	if config != nil && config.CheckpointFile != "" {
		// 单机模式：断点存本地目录（--checkpoint-file），不在目标桶产生 checkpoint 对象
		localPath = filepath.Join(config.CheckpointFile, key)
	}
	return &CheckpointManager{
		multipartUploadStore: newMultipartUploadStore(checkpoint.MultipartUploads),
		dst:                  object.DirStorage(dst),
		checkpoint:           checkpoint,
		checkpointKey:        key,
		localPath:            localPath,
		stopChan:             make(chan struct{}),
	}
}

// generateCheckpointKey creates a unique key based on src, dst and config.
// The config hash covers the same fields validated by ValidateConfig so that
// different sync configurations naturally produce different checkpoint files.
// The removed --delete-src / --perms slots stay as fixed false placeholders so
// default-config checkpoint names remain compatible.
func generateCheckpointKey(src, dst string, config *Config) string {
	h := md5.New()
	fmt.Fprintf(h, "%s|%s", src, dst)
	if config != nil {
		fmt.Fprintf(h, "|%s|%s", config.Start, config.End)
		// --delete-src / --perms 已移除；保留原来的两个字段位置（恒为 false），
		// 让使用默认配置创建的旧 checkpoint 文件名保持不变。
		fmt.Fprintf(h, "|%v|%v", false, config.DeleteDst)
		fmt.Fprintf(h, "|%v|%v|%v|%v", config.Update, config.ForceUpdate, config.Existing, config.IgnoreExisting)
		fmt.Fprintf(h, "|%v|%v|%v|%v", config.Links, config.CheckAll, config.CheckNew, config.CheckChange)
		fmt.Fprintf(h, "|%v|%v", false, config.Dirs)
		fmt.Fprintf(h, "|%d|%d|%s|%s", config.MaxSize, config.MinSize, config.MaxAge, config.MinAge)
		fmt.Fprintf(h, "|%s", config.FilesFrom)
		if config.FilesFromDigest != "" {
			fmt.Fprintf(h, "|%s", config.FilesFromDigest)
		}
		// 这些选项也影响对象内容/元数据写入结果。仅在非默认值时追加到哈希，
		// 保留默认配置既有的 checkpoint 文件名兼容性；ValidateConfig 始终逐项比较。
		if config.PreserveMeta || config.TransformMeta || config.DeleteSrcAfter || config.Inplace {
			fmt.Fprintf(h, "|meta:%v:%v|delete-src-after:%v|inplace:%v",
				config.PreserveMeta, config.TransformMeta, config.DeleteSrcAfter, config.Inplace)
		}
		if config.StorageClass != "" {
			fmt.Fprintf(h, "|storage-class:%s", config.StorageClass)
		}
		fmt.Fprintf(h, "|%v", config.MatchFullPath)
		fmt.Fprintf(h, "|%s|%s", config.StartTime.Format(time.RFC3339), config.EndTime.Format(time.RFC3339))
		fmt.Fprintf(h, "|%s|%s", strings.Join(config.Include, ","), strings.Join(config.Exclude, ","))
	}
	hash := h.Sum(nil)
	return fmt.Sprintf("%s.%x.json", checkpointPrefix, hash)
}

func (m *CheckpointManager) isCheckpointKey(key string) bool {
	return m != nil && key == m.checkpointKey
}

func checkpointTmpPrefix(key string) string {
	name := path.Base(key)
	if len(name) > 200 {
		name = name[:200]
	}
	prefix := ".jfs." + name + ".tmp."
	dir := path.Dir(key)
	if dir == "." {
		return prefix
	}
	return path.Join(dir, prefix)
}

func (m *CheckpointManager) cleanupCheckpointTmp() {
	tmpPrefix := checkpointTmpPrefix(m.checkpointKey)
	objs, err := ListAll(m.dst, tmpPrefix, "", "", true)
	if err != nil {
		logger.Warnf("Failed to list checkpoint tmp files with prefix %q: %v", tmpPrefix, err)
		return
	}
	for obj := range objs {
		if obj == nil {
			logger.Warnf("Listing checkpoint tmp files with prefix %q failed", tmpPrefix)
			return
		}
		if err := m.dst.Delete(ctx, obj.Key()); err != nil {
			logger.Warnf("Failed to delete checkpoint tmp file %q: %v", obj.Key(), err)
		}
	}
}

// Load loads checkpoint from object storage or a local file (--checkpoint-file)
func (m *CheckpointManager) Load() (*Checkpoint, error) {
	var data []byte
	var err error
	if m.localPath != "" {
		// 本地模式：直接读文件；不存在的 PathError 天然满足 os.IsNotExist
		data, err = os.ReadFile(m.localPath)
		if err != nil {
			return nil, err
		}
	} else {
		go m.cleanupCheckpointTmp()
		obj, err := m.dst.Get(ctx, m.checkpointKey, 0, -1)
		if err != nil {
			// head to wrap 404 as os.ErrNotExist
			if _, err := m.dst.Head(ctx, m.checkpointKey); os.IsNotExist(err) {
				return nil, err
			}
			return nil, err
		}
		defer obj.Close()

		data, err = io.ReadAll(obj)
		if err != nil {
			return nil, fmt.Errorf("failed to read checkpoint: %w", err)
		}
	}

	var ckpt Checkpoint
	if err := json.Unmarshal(data, &ckpt); err != nil {
		return nil, fmt.Errorf("failed to unmarshal checkpoint: %w", err)
	}
	if ckpt.MultipartUploads == nil {
		ckpt.MultipartUploads = make(map[string]*multipartUploadState)
	}
	if ckpt.UnresolvedKeys == nil {
		ckpt.UnresolvedKeys = make(map[string]struct{})
	}

	m.checkpoint = &ckpt
	m.multipartUploadStore.reset(ckpt.MultipartUploads)
	return &ckpt, nil
}

// Save saves checkpoint to object storage
func (m *CheckpointManager) Save(ckpt *Checkpoint) error {
	if ckpt.Config != nil && ckpt.Config.Dry {
		return nil
	}
	m.saveMu.Lock()
	defer m.saveMu.Unlock()
	if m.statsUpdater != nil {
		m.statsUpdater(&ckpt.Stats)
	}

	ckpt.UpdatedAt = time.Now()

	// Build a consistent, deep snapshot of the checkpoint under the relevant
	// read locks, then marshal the snapshot. This avoids racing with producer
	// goroutines that mutate PrefixState / MultipartUploads / delay-del lists
	// concurrently with json.Marshal (and previously mutated ckpt fields after
	// releasing the lock, then raced with the marshal read).
	snap := &Checkpoint{
		// Config 必须深拷贝：producer 在运行期间用 atomic 修改 Config.Limit，
		// 直接把 live 指针交给 json.Marshal 会与之数据竞争。
		Config:    ckpt.Config.SnapshotForCheckpoint(),
		Stats:     ckpt.Stats,
		UpdatedAt: ckpt.UpdatedAt,
	}

	ckpt.RLock()
	snap.UnresolvedKeys = maps.Clone(ckpt.UnresolvedKeys)
	snap.PrefixState = make(map[string]*PrefixState, len(ckpt.PrefixState))
	for name, st := range ckpt.PrefixState {
		st.RLock()
		snap.PrefixState[name] = &PrefixState{
			ListDone:      st.ListDone,
			LastListedKey: st.LastListedKey,
			ListDepth:     st.ListDepth,
			PendingKeys:   maps.Clone(st.PendingKeys),
			FailedKeys:    maps.Clone(st.FailedKeys),
			isNew:         st.isNew,
		}
		st.RUnlock()
	}

	m.multipartUploadStore.RLock()
	snap.MultipartUploads = make(map[string]*multipartUploadState, len(m.multipartUploadStore.uploads))
	for k, up := range m.multipartUploadStore.uploads {
		snap.MultipartUploads[k] = &multipartUploadState{
			Upload:    up.Upload,
			Size:      up.Size,
			Mtime:     up.Mtime,
			Parts:     maps.Clone(up.Parts),
			Checksums: maps.Clone(up.Checksums),
		}
	}
	m.multipartUploadStore.RUnlock()

	// Snapshot the global delay-delete lists under their mutexes.
	srcDelayDelMu.Lock()
	snap.SrcDelayDel = append([]string(nil), srcDelayDel...)
	srcDelayDelMu.Unlock()
	dstDelayDelMu.Lock()
	snap.DstDelayDel = append([]string(nil), dstDelayDel...)
	dstDelayDelMu.Unlock()

	ckpt.RUnlock()

	data, err := json.Marshal(snap)

	if err != nil {
		return fmt.Errorf("failed to marshal checkpoint: %w", err)
	}

	logger.Debugf("Saving checkpoint with %d prefixes, copied: %d, failed: %d",
		len(snap.PrefixState), snap.Stats.Copied, snap.Stats.Failed)
	if m.localPath != "" {
		return m.saveLocal(data)
	}
	reader := bytes.NewReader(data)
	if err := m.dst.Put(ctx, m.checkpointKey, reader); err != nil {
		return fmt.Errorf("failed to put checkpoint: %w", err)
	}

	return nil
}

// saveLocal writes the checkpoint JSON to a local file atomically
// (write temp + rename)，crash 时不会留下半个 checkpoint 文件。
func (m *CheckpointManager) saveLocal(data []byte) error {
	if err := os.MkdirAll(filepath.Dir(m.localPath), 0o755); err != nil {
		return fmt.Errorf("failed to create checkpoint dir: %w", err)
	}
	tmp := m.localPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("failed to write local checkpoint: %w", err)
	}
	if err := os.Rename(tmp, m.localPath); err != nil {
		return fmt.Errorf("failed to rename local checkpoint: %w", err)
	}
	return nil
}

// ValidateConfig checks if checkpoint config matches current config
func (m *CheckpointManager) ValidateConfig(current *Config) bool {
	old := m.checkpoint.Config
	if old == nil || current == nil {
		logger.Warnf("Checkpoint config mismatch: missing old or current config; starting fresh")
		return false
	}

	// Must match fields
	if old.Start != current.Start || old.End != current.End {
		logger.Warnf("Checkpoint config mismatch: start/end, old: %q/%q, current: %q/%q", old.Start, old.End, current.Start, current.End)
		return false
	}

	if !slices.Equal(old.Include, current.Include) || !slices.Equal(old.Exclude, current.Exclude) {
		logger.Warnf("Checkpoint config mismatch: include/exclude, old: %v/%v, current: %v/%v", old.Include, old.Exclude, current.Include, current.Exclude)
		return false
	}

	if old.DeleteDst != current.DeleteDst {
		logger.Warnf("Checkpoint config mismatch: delete-dst, old: %v, current: %v", old.DeleteDst, current.DeleteDst)
		return false
	}

	if old.Update != current.Update || old.ForceUpdate != current.ForceUpdate ||
		old.Existing != current.Existing || old.IgnoreExisting != current.IgnoreExisting {
		logger.Warnf("Checkpoint config mismatch: update strategy, old: %v/%v/%v/%v, current: %v/%v/%v/%v", old.Update, old.ForceUpdate, old.Existing, old.IgnoreExisting, current.Update, current.ForceUpdate, current.Existing, current.IgnoreExisting)
		return false
	}

	if old.Links != current.Links || old.CheckAll != current.CheckAll ||
		old.CheckNew != current.CheckNew || old.CheckChange != current.CheckChange {
		logger.Warnf("Checkpoint config mismatch: check options, old: %v/%v/%v/%v, current: %v/%v/%v/%v", old.Links, old.CheckAll, old.CheckNew, old.CheckChange, current.Links, current.CheckAll, current.CheckNew, current.CheckChange)
		return false
	}

	if old.Dirs != current.Dirs {
		logger.Warnf("Checkpoint config mismatch: dirs, old: %v, current: %v", old.Dirs, current.Dirs)
		return false
	}

	if old.MaxSize != current.MaxSize || old.MinSize != current.MinSize ||
		old.MaxAge != current.MaxAge || old.MinAge != current.MinAge {
		logger.Warnf("Checkpoint config mismatch: size/age filters, old: %v/%v/%v/%v, current: %v/%v/%v/%v", old.MaxSize, old.MinSize, old.MaxAge, old.MinAge, current.MaxSize, current.MinSize, current.MaxAge, current.MinAge)
		return false
	}

	if old.PreserveMeta != current.PreserveMeta || old.TransformMeta != current.TransformMeta ||
		old.DeleteSrcAfter != current.DeleteSrcAfter || old.Inplace != current.Inplace ||
		old.StorageClass != current.StorageClass {
		logger.Warnf("Checkpoint config mismatch: metadata/inplace/storage-class options, old: %v/%v/%v/%v/%q, current: %v/%v/%v/%v/%q",
			old.PreserveMeta, old.TransformMeta, old.DeleteSrcAfter, old.Inplace, old.StorageClass,
			current.PreserveMeta, current.TransformMeta, current.DeleteSrcAfter, current.Inplace, current.StorageClass)
		return false
	}

	if old.FilesFrom != current.FilesFrom || old.FilesFromDigest != current.FilesFromDigest {
		logger.Warnf("Checkpoint config mismatch: files-from path/content, old: %q/%s, current: %q/%s",
			old.FilesFrom, old.FilesFromDigest, current.FilesFrom, current.FilesFromDigest)
		return false
	}

	if old.MatchFullPath != current.MatchFullPath {
		logger.Warnf("Checkpoint config mismatch: match-full-path, old: %v, current: %v", old.MatchFullPath, current.MatchFullPath)
		return false
	}

	if old.StartTime != current.StartTime || old.EndTime != current.EndTime {
		logger.Warnf("Checkpoint config mismatch: time filters, old: %v/%v, current: %v/%v", old.StartTime, old.EndTime, current.StartTime, current.EndTime)
		return false
	}

	return true
}

// GetOrCreatePrefixState gets or creates a prefix state
func (m *CheckpointManager) GetOrCreatePrefixState(prefix string) *PrefixState {
	m.checkpoint.RLock()
	state, exists := m.checkpoint.PrefixState[prefix]
	m.checkpoint.RUnlock()
	if exists {
		return state
	}

	m.checkpoint.Lock()
	defer m.checkpoint.Unlock()
	if state, exists = m.checkpoint.PrefixState[prefix]; exists {
		return state
	}
	state = &PrefixState{
		PendingKeys: make(map[string]object.Object),
		FailedKeys:  make(map[string]object.Object),
		isNew:       true,
	}
	m.checkpoint.PrefixState[prefix] = state
	return state
}

// EnsurePrefixState records a prefix in the checkpoint before its listing starts.
// Hierarchical listing only registers child prefixes when they are discovered;
// the top-level prefix has no direct object to trigger AddPendingKey, so if the
// run is interrupted before listing finishes, the root prefix would be absent
// from the checkpoint and resume would silently skip unlisted root objects or
// unregistered sibling prefixes.
func (m *CheckpointManager) EnsurePrefixState(prefix string, listDepth int) {
	if m == nil {
		return
	}
	state := m.GetOrCreatePrefixState(prefix)
	state.Lock()
	if state.ListDepth < listDepth {
		state.ListDepth = listDepth
	}
	state.Unlock()
}

func (m *CheckpointManager) updatePrefixState(prefix string, update func(*PrefixState)) {
	state := m.GetOrCreatePrefixState(prefix)

	state.Lock()
	update(state)
	done := state.ListDone && len(state.PendingKeys) == 0 && len(state.FailedKeys) == 0 &&
		(m.checkpoint.Config == nil || m.checkpoint.Config.FilesFrom == "")
	state.Unlock()
	if done {
		m.checkpoint.Lock()
		delete(m.checkpoint.PrefixState, prefix)
		m.checkpoint.Unlock()
	}
}

func (m *CheckpointManager) MarkListDone(prefix string) {
	if m == nil {
		return
	}
	m.updatePrefixState(prefix, func(state *PrefixState) {
		state.ListDone = true
	})
}

type multipartUploadStore struct {
	sync.RWMutex
	uploads map[string]*multipartUploadState
}

func newMultipartUploadStore(uploads map[string]*multipartUploadState) *multipartUploadStore {
	if uploads == nil {
		uploads = make(map[string]*multipartUploadState)
	}
	return &multipartUploadStore{uploads: uploads}
}

func (state *multipartUploadState) isValid() bool {
	return state != nil && state.Upload.UploadID != "" &&
		state.Upload.MinPartSize > 0 && state.Upload.MaxCount > 0
}

func (state *multipartUploadState) isMatched(size int64, mtime time.Time) bool {
	return state.isValid() && state.Size == size && state.Mtime.Equal(mtime)
}

func (s *multipartUploadStore) reset(uploads map[string]*multipartUploadState) {
	if uploads == nil {
		uploads = make(map[string]*multipartUploadState)
	}
	s.Lock()
	s.uploads = uploads
	s.Unlock()
}

func (s *multipartUploadStore) FindMultipartUpload(key string, size int64, mtime time.Time) *object.MultipartUpload {
	s.RLock()
	defer s.RUnlock()
	if state := s.uploads[key]; state.isMatched(size, mtime) {
		return &state.Upload
	}
	return nil
}

func (s *multipartUploadStore) GetMultipartCheckpoint(key string, size int64, mtime time.Time) *multipartUploadState {
	s.RLock()
	defer s.RUnlock()
	if state := s.uploads[key]; state.isMatched(size, mtime) {
		return state
	}
	return nil
}

func (s *multipartUploadStore) PutMultipartCheckpoint(key string, state *multipartUploadState) {
	if !state.isValid() {
		return
	}
	s.Lock()
	defer s.Unlock()
	if s.uploads == nil {
		s.uploads = make(map[string]*multipartUploadState)
	}
	saved := s.uploads[key]
	if saved == nil || saved.Upload.UploadID != state.Upload.UploadID {
		s.uploads[key] = state
		return
	}
	if saved.Parts == nil {
		saved.Parts = make(map[int]object.Part)
	}
	maps.Copy(saved.Parts, state.Parts)
	if len(state.Checksums) > 0 {
		if saved.Checksums == nil {
			saved.Checksums = make(map[int]uint32)
		}
		maps.Copy(saved.Checksums, state.Checksums)
	}
}

func (s *multipartUploadStore) EnsureMultipartUploadState(key string, size int64, mtime time.Time, partSize int64, upload *object.MultipartUpload) *multipartUploadState {
	s.Lock()
	defer s.Unlock()
	if s.uploads == nil {
		s.uploads = make(map[string]*multipartUploadState)
	}
	if state := s.uploads[key]; state.isMatched(size, mtime) && state.Upload.UploadID == upload.UploadID {
		return state
	}
	savedUpload := *upload
	savedUpload.MinPartSize = int(partSize)
	state := &multipartUploadState{
		Upload:    savedUpload,
		Size:      size,
		Mtime:     mtime,
		Parts:     make(map[int]object.Part),
		Checksums: make(map[int]uint32),
	}
	s.uploads[key] = state
	return state
}

func (s *multipartUploadStore) MarkMultipartPart(key string, state *multipartUploadState, part *object.Part, chksum uint32, calChksum bool) {
	if !state.isValid() || part == nil {
		return
	}

	s.Lock()
	defer s.Unlock()
	if state.Parts == nil {
		state.Parts = make(map[int]object.Part)
	}
	state.Parts[part.Num] = *part
	if calChksum {
		if state.Checksums == nil {
			state.Checksums = make(map[int]uint32)
		}
		state.Checksums[part.Num] = chksum
	}
}

func (s *multipartUploadStore) GetMultipartPart(state *multipartUploadState, num int, calChksum bool) (*object.Part, uint32, bool) {
	if !state.isValid() {
		return nil, 0, false
	}
	s.RLock()
	defer s.RUnlock()
	part, ok := state.Parts[num]
	if !ok {
		return nil, 0, false
	}
	if !calChksum {
		return &part, 0, true
	}
	chksum, ok := state.Checksums[num]
	if !ok {
		return nil, 0, false
	}
	return &part, chksum, true
}

func (s *multipartUploadStore) FinishMultipartUpload(key string) {
	s.Lock()
	defer s.Unlock()
	delete(s.uploads, key)
}

type workerMultipartUploads struct {
	*multipartUploadStore
	dirtyParts map[string]map[int]struct{}
}

func newWorkerMultipartUploads() *workerMultipartUploads {
	return &workerMultipartUploads{
		multipartUploadStore: newMultipartUploadStore(nil),
		dirtyParts:           make(map[string]map[int]struct{}),
	}
}

func (w *workerMultipartUploads) MarkMultipartPart(key string, state *multipartUploadState, part *object.Part, chksum uint32, calChksum bool) {
	if !state.isValid() || part == nil {
		return
	}

	w.Lock()
	defer w.Unlock()
	if state.Parts == nil {
		state.Parts = make(map[int]object.Part)
	}
	state.Parts[part.Num] = *part
	if calChksum {
		if state.Checksums == nil {
			state.Checksums = make(map[int]uint32)
		}
		state.Checksums[part.Num] = chksum
	}
	if w.dirtyParts == nil {
		w.dirtyParts = make(map[string]map[int]struct{})
	}
	if w.dirtyParts[key] == nil {
		w.dirtyParts[key] = make(map[int]struct{})
	}
	w.dirtyParts[key][part.Num] = struct{}{}
}

func (w *workerMultipartUploads) FinishMultipartUpload(key string) {
	w.Lock()
	defer w.Unlock()
	delete(w.uploads, key)
	delete(w.dirtyParts, key)
}

// MarkCompleted removes a key from PendingKeys after successful completion
func (m *CheckpointManager) MarkCompleted(key string) {
	if m == nil {
		return
	}
	prefixVal, ok := m.keyPrefix.LoadAndDelete(key)
	if !ok {
		m.FinishMultipartUpload(key)
		return
	}
	prefix := prefixVal.(string)

	m.updatePrefixState(prefix, func(state *PrefixState) {
		delete(state.PendingKeys, key)
		delete(state.FailedKeys, key)
	})
	m.FinishMultipartUpload(key)
}

// MarkFailed moves a key from PendingKeys to FailedKeys
func (m *CheckpointManager) MarkFailed(key string) {
	if m == nil {
		return
	}
	prefixVal, ok := m.keyPrefix.Load(key)
	if !ok {
		return
	}
	prefix := prefixVal.(string)

	m.updatePrefixState(prefix, func(state *PrefixState) {
		objData, ok := state.PendingKeys[key]
		if !ok {
			return
		}
		delete(state.PendingKeys, key)
		state.FailedKeys[key] = objData
	})
}

func (m *CheckpointManager) AddPendingKey(prefix string, obj object.Object) {
	if m == nil {
		return
	}
	m.updatePrefixState(prefix, func(state *PrefixState) {
		state.PendingKeys[obj.Key()] = obj
		state.LastListedKey = obj.Key()
	})
	m.TrackKey(obj.Key(), prefix)
}

// AddPendingKeyKeepCursor adds a key to PendingKeys without moving LastListedKey.
// Used when re-checking restored checkpoint objects: they have already been listed,
// so re-evaluating them through produce must not rewind the listing cursor.
func (m *CheckpointManager) AddPendingKeyKeepCursor(prefix string, obj object.Object) {
	if m == nil {
		return
	}
	m.updatePrefixState(prefix, func(state *PrefixState) {
		state.PendingKeys[obj.Key()] = obj
	})
	m.TrackKey(obj.Key(), prefix)
}

func (m *CheckpointManager) UpdateLastListedKey(prefix string, obj object.Object) {
	if m == nil {
		return
	}
	m.updatePrefixState(prefix, func(state *PrefixState) {
		state.LastListedKey = obj.Key()
	})
}

// AddUnresolvedKey 把尚未解决的 src_updated / dst_missing 对象记入 checkpoint。
// 解决（成功同步/正常跳过/源对象已删除）后不会再次写入；续跑时通过
// TakeUnresolvedKeys 取出并重新经过 gate 判定。
func (m *CheckpointManager) AddUnresolvedKey(key string) {
	if m == nil {
		return
	}
	m.checkpoint.Lock()
	if m.checkpoint.UnresolvedKeys == nil {
		m.checkpoint.UnresolvedKeys = make(map[string]struct{})
	}
	m.checkpoint.UnresolvedKeys[key] = struct{}{}
	m.checkpoint.Unlock()
}

// TakeUnresolvedKeys 返回并清空 checkpoint 中待重新判定的 key 列表。
// 先清空再重新判定：这次运行中仍为 src_updated / dst_missing 的 key 会通过
// AddUnresolvedKey 重新写回，已解决的自然消失；若中途崩溃，磁盘上的旧
// checkpoint 仍保留它们。
func (m *CheckpointManager) TakeUnresolvedKeys() []string {
	if m == nil {
		return nil
	}
	m.checkpoint.Lock()
	defer m.checkpoint.Unlock()
	if len(m.checkpoint.UnresolvedKeys) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m.checkpoint.UnresolvedKeys))
	for key := range m.checkpoint.UnresolvedKeys {
		keys = append(keys, key)
	}
	m.checkpoint.UnresolvedKeys = make(map[string]struct{})
	sort.Strings(keys)
	return keys
}

func (m *CheckpointManager) TrackKey(key, prefix string) {
	if m == nil {
		return
	}
	m.keyPrefix.Store(key, prefix)
}

// GetLastListedKey returns the last listed key for a prefix, or "" if not tracked.
func (m *CheckpointManager) GetLastListedKey(prefix string) string {
	if m == nil {
		return ""
	}
	m.checkpoint.RLock()
	state, exists := m.checkpoint.PrefixState[prefix]
	m.checkpoint.RUnlock()
	if !exists {
		return ""
	}
	state.RLock()
	defer state.RUnlock()
	return state.LastListedKey
}

// RestorePrefix restores pending+failed keys for a prefix, merging failed into pending.
func (m *CheckpointManager) RestorePrefix(prefix string) (objs []object.Object, listDone bool, listDepth int, found bool) {
	if m == nil {
		return nil, false, 0, false
	}
	m.checkpoint.RLock()
	state, exists := m.checkpoint.PrefixState[prefix]
	m.checkpoint.RUnlock()
	if !exists {
		return nil, false, 0, false
	}
	if state.isNew {
		return nil, false, 0, false
	}
	if _, loaded := m.restoredPrefixes.LoadOrStore(prefix, struct{}{}); loaded {
		return nil, false, 0, true
	}
	state.Lock()
	maps.Copy(state.PendingKeys, state.FailedKeys)
	state.FailedKeys = make(map[string]object.Object)
	objs = make([]object.Object, 0, len(state.PendingKeys))
	for key, obj := range state.PendingKeys {
		m.keyPrefix.Store(key, prefix)
		objs = append(objs, obj)
	}
	listDone = state.ListDone
	listDepth = state.ListDepth
	state.Unlock()
	return objs, listDone, listDepth, true
}

// ListPrefixes returns a snapshot of all prefix keys currently tracked in checkpoint.
func (m *CheckpointManager) ListPrefixes() []string {
	if m == nil {
		return nil
	}
	m.checkpoint.RLock()
	defer m.checkpoint.RUnlock()
	prefixes := make([]string, 0, len(m.checkpoint.PrefixState))
	for prefix := range m.checkpoint.PrefixState {
		prefixes = append(prefixes, prefix)
	}
	return prefixes
}

// RegisterChildPrefix registers a child prefix discovered during listing.
func (m *CheckpointManager) RegisterChildPrefix(childPrefix string, listDepth int) {
	if m == nil {
		return
	}
	state := m.GetOrCreatePrefixState(childPrefix)
	state.Lock()
	state.ListDepth = listDepth
	state.Unlock()
}

func (m *CheckpointManager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopChan)
	})
	if m.periodicDone != nil {
		<-m.periodicDone
	}
}

// DeleteCheckpoint removes the checkpoint file from storage.
func (m *CheckpointManager) DeleteCheckpoint() error {
	m.saveMu.Lock()
	defer m.saveMu.Unlock()
	if m.localPath != "" {
		return os.Remove(m.localPath)
	}
	return m.dst.Delete(ctx, m.checkpointKey)
}

// Reset discards the current checkpoint and starts fresh with the given config.
func (m *CheckpointManager) Reset(config *Config) {
	checkpoint := newCheckpoint(config)
	m.checkpoint = checkpoint
	m.multipartUploadStore.reset(checkpoint.MultipartUploads)
}

func (m *CheckpointManager) StartPeriodicSave(interval time.Duration) {
	done := make(chan struct{})
	m.periodicDone = done
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if err := m.Save(m.checkpoint); err != nil {
					logger.Errorf("Failed to save checkpoint: %v", err)
				} else {
					logger.Debugf("Checkpoint saved at %s", time.Now().Format(time.RFC3339))
				}
			case <-m.stopChan:
				return
			}
		}
	}()
}

// installSignalHandler 安装 SIGINT/SIGTERM 收尾逻辑。只要本次运行持有需要
// 持久化的状态（checkpoint / DB 明细 / gate buffer / CSV）就安装，不能只在
// --enable-checkpoint 时安装：否则普通 `--db` 运行 Ctrl-C 后 job 永远停在
// running，异步明细与 gate buffer 也会丢。
//
// 返回值是停止函数：Sync 正常返回/出错返回时调用它移除 signal.Notify 并让
// 等待 goroutine 退出。否则每调用一次 Sync 都会残留一个等信号的 goroutine
// （以及旧 handler），同一进程多次调用会累积并在信号到来时使用过期全局状态。
func installSignalHandler(checkpointMgr *CheckpointManager) func() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	stopCh := make(chan struct{})
	var stopOnce sync.Once

	go func() {
		select {
		case <-stopCh:
			return
		case sig := <-sigChan:
			handleSignal(sig, checkpointMgr)
		}
	}()
	return func() {
		stopOnce.Do(func() {
			signal.Stop(sigChan)
			close(stopCh)
		})
	}
}

func signalJobInfo() sync_db.JobInfo {
	job := sync_db.JobInfo{ID: syncDbJobID, Status: sync_db.JobFailed, EndTime: time.Now()}
	if handled != nil {
		job.TotalObjects = handled.GetTotal()
	}
	if copied != nil {
		job.CopiedObjects = copied.Current()
	}
	if copiedBytes != nil {
		job.TotalBytes = copiedBytes.Current()
	}
	if skipped != nil {
		job.SkippedObjects = skipped.Current()
	}
	if failed != nil {
		job.FailedObjects = failed.Current()
	}
	if deleted != nil {
		job.DeletedObjects = deleted.Current()
	}
	return job
}

func handleSignal(sig os.Signal, checkpointMgr *CheckpointManager) {
	logger.Infof("Received signal %s, finalizing...", sig)
	if checkpointMgr != nil {
		checkpointMgr.Stop()
		if err := checkpointMgr.Save(checkpointMgr.checkpoint); err != nil {
			logger.Errorf("Failed to save checkpoint on signal: %v", err)
		} else {
			logger.Infof("Checkpoint saved successfully")
		}
	}

	// Flush any pending async DB writes before exiting
	if syncDbService != nil {
		if err := syncDbService.Close(); err != nil {
			logger.Errorf("Failed to flush DB audit records on signal: %v", err)
		}
		// 信号中断也要标记 job 结束，否则 jobs 表永久残留 running。
		// Close 只停异步队列，底层连接仍可用，EndJob 正常生效。
		// 计数器在 Sync 初始化过程中才创建，这里做 nil 保护，
		// 防止信号在初始化早期到达时 panic。
		_ = syncDbService.EndJob(syncDbJobID, signalJobInfo())
	}
	if gateBuf != nil {
		_ = gateBuf.Close()
	}
	if outputCSV != nil {
		outputCSV.Flush()
	}
	if outputCSVFile != nil {
		_ = outputCSVFile.Close()
	}

	// 按 POSIX 约定退出：128 + 信号值（SIGINT → 130，SIGTERM → 143），
	// 让外层脚本 / cron / 编排系统能识别"被中断"而不是"成功完成"。
	if s, ok := sig.(syscall.Signal); ok {
		os.Exit(128 + int(s))
	}
	os.Exit(1)
}

func trackCheckpointCompletion(key string, err error, mgr *CheckpointManager, config *Config) {
	if !config.EnableCheckpoint {
		return
	}
	failed := err != nil
	if errors.Is(err, os.ErrNotExist) {
		failed = false
	}
	if config.Manager != "" {
		completionMu.Lock()
		if failed {
			failedKeysBuf = append(failedKeysBuf, key)
		} else {
			completedKeysBuf = append(completedKeysBuf, key)
		}
		completionMu.Unlock()
		return
	}
	if mgr != nil {
		if failed {
			mgr.MarkFailed(key)
		} else {
			mgr.MarkCompleted(key)
		}
	}
}
