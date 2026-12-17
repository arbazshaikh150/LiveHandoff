package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"livehandoff/internal/bootstrap"
)

func main() {

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	if err := bootstrap.RunGateway(ctx); err != nil {
		log.Printf("Gateway failed: %v", err)
		os.Exit(1)
	}
}
