package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func openTest(t *testing.T, dir string) *engine {
	t.Helper()
	db, err := Open(dir)
	must(t, err)
	return db.(*engine)
}
func getFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	must(t, err)
	return b
}
func expectKey(t *testing.T, e StorageEngine, k, want string) {
	t.Helper()
	v, err := e.Get(k)
	if want == "" {
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s still present: %q, %v", k, v, err)
		}
		return
	}
	if err != nil || string(v) != want {
		t.Fatalf("%s got %q %v, want %q", k, v, err, want)
	}
}

func TestAutomaticFlushAndPinnedScan(t *testing.T) {
	dir := t.TempDir()
	e := openTest(t, dir)
	defer e.Close()
	e.limit = 6
	must(t, e.Put("a", []byte("1")))
	must(t, e.Put("a", []byte("2")))
	if e.mem.Size() != 3 {
		t.Fatal("overwriting a key grew Memtable")
	}
	must(t, e.Put("b", []byte("3")))
	if len(e.tables) != 1 || e.mem.Size() != 0 {
		t.Fatal("threshold failed to flush")
	}
	must(t, e.Flush())
	if len(e.tables) != 1 {
		t.Fatal("empty flush created a file")
	}
	it := e.Scan("", "")
	defer it.Close()
	for _, k := range []string{"a", "b", "z"} {
		must(t, e.Delete(k))
		must(t, e.Flush())
	}
	if len(e.tables) != 1 {
		t.Fatal("expected compacted generation")
	}
	expectKey(t, e, "a", "")
	expectKey(t, e, "b", "")
	for _, want := range []string{"2", "3"} {
		if !it.Next() || string(it.Value()) != want {
			t.Fatalf("old snapshot lost %s: %v", want, it.Err())
		}
	}
	if it.Next() || it.Err() != nil {
		t.Fatal("unexpected snapshot end", it.Err())
	}
	data := e.tables[0].Scan("", "")
	defer data.Close()
	if data.Next() || data.Err() != nil {
		t.Fatal("compaction retained deleted entries", data.Err())
	}
}

func TestPublicationRecovery(t *testing.T) {
	for _, stage := range []string{"flush-before", "flush-after", "compact-before", "compact-after"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			p := func(n string) string { return filepath.Join(dir, n) }
			// Legacy journal produced by the pre-SSTable engine.
			must(t, os.WriteFile(p("records.log"), []byte("{\"Key\":\"a\",\"Value\":\"b2xk\",\"Deleted\":false}\n"), 0600))
			e := openTest(t, dir)
			expectKey(t, e, "a", "old")
			must(t, e.Flush())
			must(t, e.Put("b", []byte("new")))
			must(t, e.Delete("a"))
			if stage == "flush-before" || stage == "flush-after" {
				wal := getFile(t, p("records.log"))
				manifest := getFile(t, p("MANIFEST"))
				must(t, e.Flush())
				must(t, e.Close())
				must(t, os.WriteFile(p("records.log"), wal, 0600))
				if stage == "flush-before" {
					must(t, os.WriteFile(p("MANIFEST"), manifest, 0600))
				}
			} else {
				must(t, e.Flush())
				for _, k := range []string{"c", "d"} {
					must(t, e.Put(k, []byte("new")))
					it := e.mem.Scan("", "")
					must(t, e.install(it, false))
					must(t, it.Close())
					e.mem = newMemory()
					must(t, e.wal.Truncate())
				}
				manifest := getFile(t, p("MANIFEST"))
				old := map[string][]byte{}
				for _, g := range e.tables {
					name := tableName(g.id)
					old[name] = getFile(t, p(name))
				}
				must(t, e.compact())
				must(t, e.Close())
				for name, data := range old {
					must(t, os.WriteFile(p(name), data, 0600))
				}
				if stage == "compact-before" {
					must(t, os.WriteFile(p("MANIFEST"), manifest, 0600))
				}
			}
			e = openTest(t, dir)
			defer e.Close()
			expectKey(t, e, "a", "")
			expectKey(t, e, "b", "new")
			if stage == "compact-before" || stage == "compact-after" {
				expectKey(t, e, "d", "new")
			}
			must(t, e.Put("e", []byte("ok")))
			must(t, e.Flush())
			expectKey(t, e, "e", "ok")
		})
	}
}
func TestSparseIndexRange(t *testing.T) {
	e := openTest(t, t.TempDir())
	defer e.Close()
	for i := range 400 {
		key := fmt.Sprintf("%04d", i)
		must(t, e.mem.Put(key, []byte(key)))
	}
	must(t, e.Flush())
	expectKey(t, e, "0128", "0128")
	expectKey(t, e, "0399", "0399")
	it := e.Scan("0127", "0130")
	defer it.Close()
	for _, key := range []string{"0127", "0128", "0129"} {
		if !it.Next() || it.Key() != key {
			t.Fatalf("expected %s", key)
		}
	}
	if it.Next() || it.Err() != nil {
		t.Fatal("range end", it.Err())
	}
}
