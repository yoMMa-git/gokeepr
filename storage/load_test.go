package storage

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gokeepr/catalog"
)

type salesRows struct {
	cursor
	pos, stop, perShop int
}

func (s *salesRows) Next() bool {
	if s.pos >= s.stop {
		return false
	}
	shop := s.pos/s.perShop + 1
	id := s.pos%s.perShop + 1
	s.pos++
	s.key = fmt.Sprintf("rows/sales/%016x!%016x!", uint64(shop)^(1<<63), uint64(id)^(1<<63))
	s.value = []byte(fmt.Sprintf(`{"shop":"%d","id":"%d","price":"%d"}`, shop, id, (id-1)%100+1))
	return true
}
func seedSales(t *testing.T, dir string, rows int) {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schema := catalog.Schema{Table: "sales", Columns: []catalog.Column{{Name: "shop", Type: catalog.TypeInt}, {Name: "id", Type: catalog.TypeInt}, {Name: "price", Type: catalog.TypeFloat}}, PartitionKey: "shop", ClusteringKey: []string{"id"}}
	b, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Put("schema/sales", b); err != nil {
		t.Fatal(err)
	}
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < rows; start += rows / 2 {
		it := &salesRows{pos: start, stop: start + rows/2, perShop: rows / 100}
		if err = db.(*engine).install(it, false); err != nil {
			t.Fatal(err)
		}
	}
}
func loadServer(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "gokeepr")
	if out, err := exec.Command("go", "build", "-o", bin, "../cmd/server").CombinedOutput(); err != nil {
		t.Fatalf("build: %s: %v", out, err)
	}
	cmd := exec.Command(bin, "-data", dir, "-addr", "127.0.0.1:0")
	pipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Signal(os.Interrupt); cmd.Wait() })
	r := bufio.NewReader(pipe)
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("server startup: %s %v", line, err)
	}
	_, addr, ok := strings.Cut(line, "GoKeepr listening on ")
	if !ok {
		t.Fatalf("server startup: %s", line)
	}
	addr, _, _ = strings.Cut(addr, ",")
	go io.Copy(io.Discard, r)
	return "http://" + addr + "/query"
}

type metric struct {
	fn   string
	want float64
}

func metrics(perShop, shops int) []metric {
	n := perShop * shops
	tail := perShop % 100
	sum := float64((perShop/100*5050 + tail*(tail+1)/2) * shops)
	return []metric{{"COUNT(*)", float64(n)}, {"SUM(price)", sum}, {"MIN(price)", 1}, {"MAX(price)", float64(min(perShop, 100))}, {"AVG(price)", sum / float64(n)}}
}
func sampleQuery(client *http.Client, url, where string, m metric) (time.Duration, error) {
	b, _ := json.Marshal(map[string]string{"query": "SELECT " + m.fn + " FROM sales" + where})
	start := time.Now()
	res, err := client.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	elapsed := time.Since(start)
	if err != nil {
		return 0, err
	}
	var out struct{ Value *float64 }
	if res.StatusCode != 200 || json.Unmarshal(body, &out) != nil || out.Value == nil || *out.Value != m.want {
		return 0, fmt.Errorf("%s: expected %v, got %s", m.fn, m.want, body)
	}
	return elapsed, nil
}
func TestAnalyticsLoad(t *testing.T) {
	if os.Getenv("GOKEEPR_LOAD") != "1" {
		t.Skip("set GOKEEPR_LOAD=1 to run the disk-backed HTTP load test")
	}
	rows := 1000000
	if v := os.Getenv("GOKEEPR_ROWS"); v != "" {
		var err error
		rows, err = strconv.Atoi(v)
		if err != nil || rows < 100 || rows%100 != 0 {
			t.Fatal("GOKEEPR_ROWS must be a positive multiple of 100")
		}
	}
	dir := t.TempDir()
	start := time.Now()
	seedSales(t, dir, rows)
	prep := time.Since(start)
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var size int64
	var tables int
	for _, f := range files {
		st, err := f.Info()
		if err != nil {
			t.Fatal(err)
		}
		size += st.Size()
		if strings.HasSuffix(f.Name(), ".sst") {
			tables++
		}
	}
	t.Logf("rows=%d Go=%s CPUs=%d GOMAXPROCS=%d files=%d bytes (%d SSTables) prepare=%v", rows, runtime.Version(), runtime.NumCPU(), runtime.GOMAXPROCS(0), size, tables, prep)
	url := loadServer(t, dir)
	client := &http.Client{Timeout: 2 * time.Minute}
	defer client.CloseIdleConnections()
	for _, shops := range []int{100, 1} {
		where := ""
		if shops == 1 {
			where = " WHERE shop=1"
		}
		for _, m := range metrics(rows/100, shops) {
			var times [4]time.Duration
			for i := range times {
				times[i], err = sampleQuery(client, url, where, m)
				if err != nil {
					t.Fatal(err)
				}
			}
			slices.Sort(times[1:])
			t.Logf("%d shops %s first=%v median=%v", shops, m.fn, times[0], times[2])
		}
	}
	errs := make(chan error, 20)
	var wg sync.WaitGroup
	start = time.Now()
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, m := range metrics(rows/100, 100) {
				if _, err := sampleQuery(client, url, "", m); err != nil {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(errs)
	t.Logf("4 clients / 20 requests: total=%v rate=%.3f req/s errors=%d", elapsed, 20/elapsed.Seconds(), len(errs))
	for err := range errs {
		t.Error(err)
	}
}
