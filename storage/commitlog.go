package storage

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"syscall"
)

type LogRecord struct {
	key       string
	value     []byte
	Tombstone bool // true будет означать, что ключ удалён
}

type CommitLog interface {
	Append(record LogRecord) error
	Replay(apply func(LogRecord) error) error
	Truncate() error
	Close() error
}

type record struct {
	Key     string
	Value   []byte
	Deleted bool
}
type journal struct{ f *os.File }

func openJournal(path string) (*journal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock journal: %w", err)
	}
	return &journal{f}, nil
}
func (j *journal) Append(r LogRecord) error {
	err := json.NewEncoder(j.f).Encode(record{r.key, r.value, r.Tombstone})
	if err != nil {
		return err
	}
	return j.f.Sync()
}
func (j *journal) Replay(apply func(LogRecord) error) error {
	if _, err := j.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	b := bufio.NewReader(j.f)
	var pos int64
	for {
		line, err := b.ReadBytes('\n')
		if err == io.EOF {
			if len(line) > 0 {
				return j.f.Truncate(pos)
			}
			return nil
		}
		if err != nil {
			return err
		}
		var r record
		if err = json.Unmarshal(line, &r); err != nil {
			return fmt.Errorf("invalid log at offset %d: %w", pos, err)
		}
		if err = apply(LogRecord{r.Key, r.Value, r.Deleted}); err != nil {
			return err
		}
		pos += int64(len(line))
	}
}
func (j *journal) Truncate() error {
	if err := j.f.Truncate(0); err != nil {
		return err
	}
	return j.f.Sync()
}
func (j *journal) Close() error { return j.f.Close() }
