package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/anuj-dhakrey/redis-clone/aof"
	"github.com/anuj-dhakrey/redis-clone/server"
)

func main() {
	port := flag.Int("port", 6380, "TCP port to listen on")
	aofPath := flag.String("aof", "appendonly.aof", "Path to AOF file")
	aofEnabled := flag.Bool("appendonly", true, "Enable AOF persistence")
	aofSync := flag.String("aof-sync", "everysec", "AOF fsync policy: always, everysec, no")
	flag.Parse()

	var syncPolicy aof.SyncPolicy
	switch *aofSync {
	case "always":
		syncPolicy = aof.SyncAlways
	case "everysec":
		syncPolicy = aof.SyncEverySec
	case "no":
		syncPolicy = aof.SyncNo
	default:
		log.Fatalf("invalid aof-sync policy: %s", *aofSync)
	}

	cfg := server.Config{
		Port:       *port,
		AOFPath:    *aofPath,
		AOFEnabled: *aofEnabled,
		AOFSync:    syncPolicy,
	}

	srv, err := server.New(cfg)
	if err != nil {
		log.Fatalf("failed to create server: %v", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("Received shutdown signal...")
		srv.Shutdown()
		os.Exit(0)
	}()

	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
