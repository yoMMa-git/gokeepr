package storage

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
)

type SSTable interface {
	Get(key string) ([]byte, error)
	Scan(from, to string) Iterator
	Size() int64
}

type SSTableWriter interface {
	Add(key string, value []byte, tombstone bool) error
	Finish() (SSTable, error)
}

// Записи: uint32 - длина ключа, uint32 - длина значения, байт удаления, key, value.
// Футер: JSON, uint64 оффсет индекса, 4 байта формата сигнатуры.
const stride = 128

type sample struct {
	Key    string
	Offset int64
}
type diskTable struct {
	path      string
	index     []sample
	end, size int64
}
type tableWriter struct {
	f        *os.File
	b        *bufio.Writer
	samples  []sample
	offset   int64
	count    int
	previous string
}

func writer(path string) (*tableWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	return &tableWriter{f: f, b: bufio.NewWriterSize(f, 64<<10)}, nil
}
func (w *tableWriter) Add(k string, v []byte, del bool) error {
	if w.count > 0 && k <= w.previous {
		return errors.New("SSTable keys must increase")
	}
	if uint64(len(k)) > 1<<32-1 || uint64(len(v)) > 1<<32-1 {
		return errors.New("record too large")
	}
	if w.count%stride == 0 {
		w.samples = append(w.samples, sample{k, w.offset})
	}
	var h [9]byte
	binary.LittleEndian.PutUint32(h[:4], uint32(len(k)))
	binary.LittleEndian.PutUint32(h[4:8], uint32(len(v)))
	if del {
		h[8] = 1
	}
	if _, err := w.b.Write(h[:]); err != nil {
		return err
	}
	if _, err := w.b.WriteString(k); err != nil {
		return err
	}
	if _, err := w.b.Write(v); err != nil {
		return err
	}
	w.count++
	w.previous = k
	w.offset += int64(9 + len(k) + len(v))
	return nil
}
func (w *tableWriter) Finish() (SSTable, error) {
	defer w.f.Close()
	if err := json.NewEncoder(w.b).Encode(w.samples); err != nil {
		return nil, err
	}
	var foot [12]byte
	binary.LittleEndian.PutUint64(foot[:8], uint64(w.offset))
	copy(foot[8:], "GKS1")
	if _, err := w.b.Write(foot[:]); err != nil {
		return nil, err
	}
	if err := w.b.Flush(); err != nil {
		return nil, err
	}
	if err := w.f.Sync(); err != nil {
		return nil, err
	}
	return openTable(w.f.Name())
}
func openTable(path string) (*diskTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	var foot [12]byte
	if _, err = f.ReadAt(foot[:], st.Size()-12); err != nil {
		return nil, err
	}
	end := int64(binary.LittleEndian.Uint64(foot[:8]))
	if string(foot[8:]) != "GKS1" || end < 0 || end > st.Size()-12 {
		return nil, fmt.Errorf("invalid SSTable footer: %s", path)
	}
	t := &diskTable{path: path, end: end, size: st.Size()}
	if err = json.NewDecoder(io.NewSectionReader(f, end, st.Size()-12-end)).Decode(&t.index); err != nil {
		return nil, err
	}
	if end > 0 && (len(t.index) == 0 || t.index[0].Offset != 0) {
		return nil, errors.New("missing initial index entry")
	}
	for i, x := range t.index {
		if x.Offset < 0 || x.Offset >= end || i > 0 && (x.Key <= t.index[i-1].Key || x.Offset <= t.index[i-1].Offset) {
			return nil, errors.New("invalid sparse index")
		}
	}
	return t, nil
}
func (t *diskTable) Size() int64 { return t.size }
func (t *diskTable) Scan(from, to string) Iterator {
	i := &diskIter{from: from, to: to}
	f, err := os.Open(t.path)
	if err != nil {
		i.err = err
		return i
	}
	i.f = f
	n := sort.Search(len(t.index), func(j int) bool { return t.index[j].Key > from })
	var offset int64
	if n > 0 {
		offset = t.index[n-1].Offset
	}
	i.remaining = t.end - offset
	i.reader = bufio.NewReader(io.NewSectionReader(f, offset, i.remaining))
	return i
}
func (t *diskTable) Get(k string) ([]byte, error) {
	i := t.Scan(k, k+"\x00")
	defer i.Close()
	if i.Next() {
		if i.Tombstone() {
			return nil, ErrDeleted
		}
		return i.Value(), nil
	}
	if i.Err() != nil {
		return nil, i.Err()
	}
	return nil, ErrNotFound
}

type diskIter struct {
	cursor
	f         *os.File
	reader    *bufio.Reader
	remaining int64
	from, to  string
}

func (i *diskIter) Next() bool {
	for i.err == nil && i.remaining > 0 {
		var h [9]byte
		if _, i.err = io.ReadFull(i.reader, h[:]); i.err != nil {
			return false
		}
		kl := int64(binary.LittleEndian.Uint32(h[:4]))
		vl := int64(binary.LittleEndian.Uint32(h[4:8]))
		if 9+kl+vl > i.remaining || h[8] > 1 {
			i.err = errors.New("invalid SSTable record")
			return false
		}
		key := make([]byte, kl)
		if _, i.err = io.ReadFull(i.reader, key); i.err != nil {
			return false
		}
		k := string(key)
		if i.to != "" && k >= i.to {
			i.remaining = 0
			return false
		}
		i.remaining -= 9 + kl + vl
		if k < i.from {
			_, i.err = i.reader.Discard(int(vl))
			continue
		}
		v := make([]byte, vl)
		if _, i.err = io.ReadFull(i.reader, v); i.err != nil {
			return false
		}
		i.entry = entry{k, v, h[8] == 1}
		return true
	}
	return false
}
func (i *diskIter) Close() error {
	if i.f == nil {
		return nil
	}
	err := i.f.Close()
	i.f = nil
	return err
}
