// Command relay runs the cross-shard journal propagation service. It tails
// one source shard's event stream and mirrors inter-shard clearing legs to
// their target shards idempotently, so a cross-shard payment recorded on the
// source shard eventually lands on the target shard without 2PC.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ledgerline/ledgerline-relay/internal/engineclient"
	"github.com/ledgerline/ledgerline-relay/internal/relay"
	"github.com/ledgerline/ledgerline-relay/internal/stream"
)

func main() {
	sourceShard := flag.String("source-shard", "", "shard id whose event stream is tailed (required)")
	shards := flag.String("shards", "", "shard routes: id=host:port,host:port;id2=... (required)")
	apiKey := flag.String("api-key", "", "engine admin API key when auth is enabled")
	httpAddr := flag.String("http-addr", "127.0.0.1:8990", "health endpoint address")
	flag.Parse()

	if *sourceShard == "" || strings.TrimSpace(*shards) == "" {
		log.Fatal("relay: -source-shard and -shards are required")
	}
	logger := log.New(os.Stderr, "ledgerline-relay ", log.LstdFlags)

	routes, err := parseShards(*shards)
	if err != nil {
		log.Fatalf("relay: %v", err)
	}
	clients := make(map[string]relay.ShardClient, len(routes))
	for id, nodes := range routes {
		c := engineclient.New(nodes)
		c.APIKey = *apiKey
		clients[id] = c
	}
	sourceNodes, ok := routes[*sourceShard]
	if !ok {
		log.Fatalf("relay: source shard %q not in -shards", *sourceShard)
	}

	r := relay.New(*sourceShard, clients)
	r.Logger = logger

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st := &stream.Streamer{Nodes: sourceNodes, APIKey: *apiKey, Handler: r.HandleEvent, Logger: logger}
	go func() {
		if err := st.Run(ctx); err != nil && ctx.Err() == nil {
			logger.Printf("event stream stopped: %v", err)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"state":"ok"}`))
	})
	logger.Printf("relaying source shard %s %v -> shards %v", *sourceShard, sourceNodes, routeIDs(routes))
	srv := &http.Server{Addr: *httpAddr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("server exited: %v", err)
		}
	}()
	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	logger.Printf("relay stopped")
}

func parseShards(spec string) (map[string][]string, error) {
	out := make(map[string][]string)
	for _, part := range strings.Split(spec, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, nodes, found := strings.Cut(part, "=")
		if !found || strings.TrimSpace(id) == "" || strings.TrimSpace(nodes) == "" {
			return nil, errBadShard(part)
		}
		out[strings.TrimSpace(id)] = splitTrim(nodes)
	}
	if len(out) == 0 {
		return nil, errBadShard(spec)
	}
	return out, nil
}

func errBadShard(part string) error {
	return fmt.Errorf("bad -shards entry %q, want id=host:port,host:port", part)
}

func routeIDs(m map[string][]string) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	return ids
}

func splitTrim(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
