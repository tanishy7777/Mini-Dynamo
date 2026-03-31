package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"minidynamo/internal/cluster"
	"minidynamo/internal/node"
	"minidynamo/internal/store"
)

func main() {
	configPath := flag.String("config", "configs/node1.yaml", "path to node config")
	flag.Parse()

	cfg, err := cluster.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	path := filepath.Join(cfg.DataDir, cfg.NodeID+".json")
	st, err := store.NewMemory(path)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := node.New(cfg, st).Serve(ctx); err != nil {
		log.Fatal(err)
	}
}
