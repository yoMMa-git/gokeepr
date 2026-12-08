package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRecoverInterruptedAppend(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if other, err := Open(dir); err == nil {
		other.Close()
		t.Fatal("second writer opened journal")
	}
	if err = e.Put("keep", []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err = e.Put("remove", []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err = e.Delete("remove"); err != nil {
		t.Fatal(err)
	}
	if err = e.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "records.log"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteString("{"); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.Put("new", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if err = e.Close(); err != nil {
		t.Fatal(err)
	}
	e, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for k, want := range map[string]string{"keep": "value", "new": "ok"} {
		v, err := e.Get(k)
		if err != nil || string(v) != want {
			t.Fatalf("%s: %q, %v", k, v, err)
		}
	}
	if _, err = e.Get("remove"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted key: %v", err)
	}
}
