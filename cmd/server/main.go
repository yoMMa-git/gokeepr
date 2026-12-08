package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gokeepr/query"
	"gokeepr/storage"
)

func api(db *query.Database) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /flush", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Flush(); err != nil {
			log.Print(err)
			reply(w, 500, map[string]string{"error": "flush failed"})
			return
		}
		reply(w, 200, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("POST /query", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Query string `json:"query"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&in); err != nil || dec.Decode(new(any)) != io.EOF {
			reply(w, 400, map[string]string{"error": "expected one JSON object with a query string (max 1 MiB)"})
			return
		}
		st, err := (query.CQL{}).Parse(in.Query)
		if err != nil {
			reply(w, 400, map[string]string{"error": err.Error()})
			return
		}
		result, err := db.Execute(st)
		if err != nil {
			if errors.Is(err, query.ErrQuery) {
				reply(w, 400, map[string]string{"error": err.Error()})
			} else {
				log.Print(err)
				reply(w, 500, map[string]string{"error": "storage failure"})
			}
			return
		}
		switch {
		case st.Agg != "":
			var v any = result.Value
			if result.Null {
				v = nil
			}
			reply(w, 200, map[string]any{"value": v})
		case st.Kind == "SELECT":
			reply(w, 200, map[string]any{"rows": result.Rows})
		default:
			reply(w, 200, map[string]bool{"ok": true})
		}
	})
	return mux
}
func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	dir := flag.String("data", "data", "database directory")
	flag.Parse()
	engine, err := storage.Open(*dir)
	if err != nil {
		log.Fatal(err)
	}
	defer engine.Close()
	server := &http.Server{Addr: *addr, Handler: api(query.NewDatabase(engine)), ReadTimeout: 15 * time.Second, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		server.Shutdown(shutdown)
		close(done)
	}()
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("GoKeepr listening on %s, data directory %s", listener.Addr(), *dir)
	if err = server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-done
}
