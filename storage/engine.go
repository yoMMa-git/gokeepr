package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

type StorageEngine interface {
	Put(key string, value []byte) error
	Get(key string) ([]byte, error)
	Delete(key string) error
	Scan(from, to string) Iterator
	Flush() error
	Close() error
}

const flushBytes = 4 << 20
const compactAt = 4

type generation struct {
	id uint64
	SSTable
}
type engine struct {
	mu     sync.RWMutex
	dir    string
	wal    CommitLog
	mem    Memtable
	tables []generation
	limit  int
	failed error
}

func tableName(id uint64) string { return fmt.Sprintf("table-%020d.sst", id) }
func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func Open(dir string) (StorageEngine, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	log, err := openJournal(filepath.Join(dir, "records.log"))
	if err != nil {
		return nil, err
	}
	e := &engine{dir: dir, wal: log, mem: newMemory(), limit: flushBytes}
	if err = e.restore(); err != nil {
		log.Close()
		return nil, err
	}
	return e, nil
}
func (e *engine) restore() error {
	body, err := os.ReadFile(filepath.Join(e.dir, "MANIFEST"))
	var ids []uint64
	if err == nil {
		if err = json.Unmarshal(body, &ids); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	active := map[string]bool{}
	for n, id := range ids {
		if id == 0 || n > 0 && id <= ids[n-1] {
			return errors.New("invalid generation order")
		}
		name := tableName(id)
		t, err := openTable(filepath.Join(e.dir, name))
		if err != nil {
			return err
		}
		active[name] = true
		e.tables = append(e.tables, generation{id, t})
	}
	files, err := os.ReadDir(e.dir)
	if err != nil {
		return err
	}
	for _, f := range files {
		name := f.Name()
		id, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(name, "table-"), ".sst"), 10, 64)
		if err == nil && name == tableName(id) && !active[name] {
			if err = os.Remove(filepath.Join(e.dir, name)); err != nil {
				return err
			}
		}
	}
	if err = syncDir(e.dir); err != nil {
		return err
	}
	if err = e.wal.Replay(e.apply); err != nil {
		return err
	}
	if e.mem.Size() >= e.limit {
		return e.flush()
	}
	return e.compact()
}
func (e *engine) apply(r LogRecord) error {
	if r.Tombstone {
		return e.mem.Delete(r.key)
	}
	return e.mem.Put(r.key, r.value)
}
func (e *engine) write(r LogRecord) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failed != nil {
		return e.failed
	}
	err := e.wal.Append(r)
	if err == nil {
		err = e.apply(r)
	}
	if err == nil && e.mem.Size() >= e.limit {
		err = e.flush()
	}
	e.failed = err
	return err
}
func (e *engine) Put(k string, v []byte) error { return e.write(LogRecord{key: k, value: v}) }
func (e *engine) Delete(k string) error        { return e.write(LogRecord{key: k, Tombstone: true}) }
func (e *engine) Get(k string) ([]byte, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.failed != nil {
		return nil, e.failed
	}
	v, err := e.mem.Get(k)
	for n := len(e.tables) - 1; n >= 0 && errors.Is(err, ErrNotFound); n-- {
		v, err = e.tables[n].Get(k)
	}
	if errors.Is(err, ErrDeleted) {
		return nil, ErrNotFound
	}
	return v, err
}
func (e *engine) sources(from, to string) []Iterator {
	var s []Iterator
	for n := len(e.tables) - 1; n >= 0; n-- {
		s = append(s, e.tables[n].Scan(from, to))
	}
	return s
}
func (e *engine) Scan(from, to string) Iterator {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.failed != nil {
		return &memoryIter{cursor: cursor{err: e.failed}}
	}
	return merge(append([]Iterator{e.mem.Scan(from, to)}, e.sources(from, to)...))
}
func (e *engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.failed = os.ErrClosed
	return e.wal.Close()
}

func (e *engine) Flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failed != nil {
		return e.failed
	}
	e.failed = e.flush()
	return e.failed
}
func (e *engine) flush() error {
	if e.mem.Size() > 0 {
		it := e.mem.Scan("", "")
		defer it.Close()
		if err := e.install(it, false); err != nil {
			return err
		}
		if err := e.wal.Truncate(); err != nil {
			return err
		}
		e.mem = newMemory()
	}
	return e.compact()
}
func (e *engine) compact() error {
	if len(e.tables) < compactAt {
		return nil
	}
	it := merge(e.sources("", ""))
	defer it.Close()
	return e.install(it, true)
}

// install публикует неизменяемый файл только после завершения записи.
// В Linux итератор может читать файл поколения через открытый дескриптор
// даже после удаления записи о файле из каталога.
func (e *engine) install(it Iterator, replace bool) error {
	id := uint64(1)
	if len(e.tables) > 0 {
		id = e.tables[len(e.tables)-1].id + 1
	}
	path := filepath.Join(e.dir, tableName(id))
	w, err := writer(path)
	if err != nil {
		return err
	}
	table, err := writeTable(w, it)
	if err != nil {
		w.f.Close()
		return err
	}
	old := e.tables
	next := slices.Clone(old)
	if replace {
		next = nil
	}
	next = append(next, generation{id, table})
	if err = e.publish(next); err != nil {
		return err
	}
	e.tables = next
	if replace {
		for _, g := range old {
			if err = os.Remove(filepath.Join(e.dir, tableName(g.id))); err != nil {
				return err
			}
		}
	}
	return nil
}
func writeTable(w SSTableWriter, it Iterator) (SSTable, error) {
	for it.Next() {
		if err := w.Add(it.Key(), it.Value(), it.Tombstone()); err != nil {
			return nil, err
		}
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return w.Finish()
}
func (e *engine) publish(next []generation) error {
	ids := make([]uint64, len(next))
	for i, g := range next {
		ids[i] = g.id
	}
	// Синхронизируем каталог, чтобы запись о файле SSTable сохранилась на диске
	// до публикации имени файла в манифесте.
	if err := syncDir(e.dir); err != nil {
		return err
	}
	path := filepath.Join(e.dir, "MANIFEST.tmp")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(ids)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(path, filepath.Join(e.dir, "MANIFEST")); err != nil {
		return err
	}
	return syncDir(e.dir)
}
