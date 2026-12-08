package storage

import (
	"bytes"
	"sort"
)

type Memtable interface {
	Get(key string) ([]byte, error)
	Put(key string, value []byte) error
	Delete(key string) error
	Scan(from, to string) Iterator
	Size() int
}

type entry struct {
	key     string
	value   []byte
	deleted bool
}
type memory struct {
	rows map[string]entry
	size int
}

func newMemory() *memory { return &memory{rows: make(map[string]entry)} }
func (m *memory) set(e entry) error {
	if old, ok := m.rows[e.key]; ok {
		m.size -= len(old.key) + len(old.value) + 1
	}
	m.size += len(e.key) + len(e.value) + 1
	m.rows[e.key] = e
	return nil
}
func (m *memory) Put(k string, v []byte) error { return m.set(entry{k, bytes.Clone(v), false}) }
func (m *memory) Delete(k string) error        { return m.set(entry{key: k, deleted: true}) }
func (m *memory) Get(k string) ([]byte, error) {
	e, ok := m.rows[k]
	if !ok {
		return nil, ErrNotFound
	}
	if e.deleted {
		return nil, ErrDeleted
	}
	return bytes.Clone(e.value), nil
}
func (m *memory) Size() int { return m.size }
func (m *memory) Scan(from, to string) Iterator {
	it := &memoryIter{}
	for k, e := range m.rows {
		if k >= from && (to == "" || k < to) {
			it.rows = append(it.rows, e)
		}
	}
	sort.Slice(it.rows, func(i, j int) bool { return it.rows[i].key < it.rows[j].key })
	return it
}

type cursor struct {
	entry
	err error
}

func (c *cursor) Key() string     { return c.key }
func (c *cursor) Value() []byte   { return bytes.Clone(c.value) }
func (c *cursor) Tombstone() bool { return c.deleted }
func (c *cursor) Err() error      { return c.err }
func (c *cursor) Close() error    { return nil }

type memoryIter struct {
	cursor
	rows []entry
}

func (i *memoryIter) Next() bool {
	if len(i.rows) == 0 {
		return false
	}
	i.entry = i.rows[0]
	i.rows = i.rows[1:]
	return true
}
