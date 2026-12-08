package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gokeepr/query"
	"gokeepr/storage"
)

func TestLocalDatabase(t *testing.T) {
	dir := t.TempDir()
	open := func() (storage.StorageEngine, http.Handler) {
		e, err := storage.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		return e, api(query.NewDatabase(e))
	}
	e, h := open()
	defer func() { e.Close() }()
	check := func(cql string, status int, want string) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"query": cql})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/query", bytes.NewReader(body)))
		if w.Code != status || (want != "" && w.Body.String() != want+"\n") {
			t.Fatalf("%s: %d %s", cql, w.Code, w.Body.String())
		}
	}
	check("CREATE TABLE sales (shop text, id int, price float, PRIMARY KEY (shop,id))", 200, `{"ok":true}`)
	check("INSERT INTO sales (shop,id,price) VALUES ('A',10,3.5)", 200, "")
	check("INSERT INTO sales (shop,id,price) VALUES ('A',-2,2.5)", 200, "")
	check("INSERT INTO sales (shop,id) VALUES ('A',10)", 200, "")
	check("INSERT INTO sales (shop,id) VALUES ('B',2)", 200, "")
	for fn, want := range map[string]string{"AVG(price)": "3", "SUM(price)": "6", "MIN(price)": "2.5", "MAX(price)": "3.5", "COUNT(price)": "2", "COUNT(*)": "3"} {
		check("SELECT "+fn+" FROM sales", 200, `{"value":`+want+`}`)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e, h = open()
	check("SELECT id FROM sales WHERE shop='A'", 200, `{"rows":[{"id":-2},{"id":10}]}`)
	check("DELETE FROM sales WHERE shop='A'", 400, "")
	check("DELETE FROM sales WHERE shop='A' AND id=-2", 200, "")
	check("SELECT COUNT(*) FROM sales WHERE shop='A'", 200, `{"value":1}`)
	check("SELECT AVG(price) FROM sales WHERE shop='B'", 200, `{"value":null}`)
	check("SELECT * FROM sales WHERE id=2", 400, "")
	check("INSERT INTO sales (shop,id) VALUES ('X','oops')", 400, "")
}

func TestSalesAcrossGenerations(t *testing.T) {
	dir := t.TempDir()
	var e storage.StorageEngine
	var h http.Handler
	open := func() {
		var err error
		e, err = storage.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		h = api(query.NewDatabase(e))
	}
	open()
	defer func() { e.Close() }()
	post := func(path, q, want string) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"query": q})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", path, bytes.NewReader(body)))
		if w.Code != 200 || w.Body.String() != want+"\n" {
			t.Fatalf("%s %s: %d %s", path, q, w.Code, w.Body.String())
		}
	}
	write := func(q string) { post("/query", q, `{"ok":true}`) }
	flush := func() { post("/flush", "", `{"ok":true}`) }
	check := func() {
		post("/query", "SELECT id FROM sales WHERE shop=1", `{"rows":[{"id":1},{"id":3}]}`)
		for fn, want := range map[string]string{"COUNT(*)": "2", "SUM(price)": "70", "AVG(price)": "35"} {
			post("/query", "SELECT "+fn+" FROM sales", `{"value":`+want+`}`)
		}
	}
	write("CREATE TABLE sales (shop int,id int,price float, PRIMARY KEY(shop,id))")
	for i := 1; i <= 3; i++ {
		write(fmt.Sprintf("INSERT INTO sales (shop,id,price) VALUES (1,%d,%d)", i, i*10))
	}
	flush()
	write("INSERT INTO sales (shop,id,price) VALUES (1,1,40)")
	write("DELETE FROM sales WHERE shop=1 AND id=2")
	check()
	flush()
	check()
	for range 2 {
		write("INSERT INTO sales (shop,id) VALUES (1,3)")
		flush()
	}
	check()
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	open()
	check()
}

func TestHTTPAutomaticFlush(t *testing.T) {
	dir := t.TempDir()
	e, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	h := api(query.NewDatabase(e))
	send := func(q string) string {
		t.Helper()
		body, err := json.Marshal(map[string]string{"query": q})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/query", bytes.NewReader(body)))
		if w.Code != 200 {
			t.Fatalf("HTTP %d: %s", w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	send("CREATE TABLE payloads (id int, body text, PRIMARY KEY (id))")
	payload := strings.Repeat("x", 800000)
	for i := range 6 {
		send(fmt.Sprintf("INSERT INTO payloads (id, body) VALUES (%d,'%s')", i, payload))
	}
	if _, err = os.Stat(filepath.Join(dir, "MANIFEST")); err != nil {
		t.Fatal("automatic flush:", err)
	}
	if got := send("SELECT COUNT(*) FROM payloads"); got != "{\"value\":6}\n" {
		t.Fatal(got)
	}
}
