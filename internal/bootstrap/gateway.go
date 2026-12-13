package bootstrap

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"

	"livehandoff/internal/config"
	"livehandoff/internal/infrastructure/postgres"
)

func RunGateway(ctx context.Context) error {
	// 1. Load configuration
	cfg, err := config.Load("configs/gateway.yaml")
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// 2. Initialize database
	db, err := postgres.NewConnection(ctx, cfg.Database)
	if err != nil {
		return err
	}

	// 3. Close pool when application exits
	defer db.Close()

	log.Println("Database connected successfully")

	// 4. Test database query
	var version string
	err = db.QueryRow(ctx, "SELECT version()").Scan(&version)
	if err != nil {
		return err
	}

	log.Println(version)

	// TODO: Initialize repositories
	// TODO: Initialize services
	// TODO: Initialize Kafka
	addr := net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.Port))
	log.Printf("Starting HTTP server on %s", addr)
	if err := http.ListenAndServe(addr, http.NewServeMux()); err != nil {
		return fmt.Errorf("start HTTP server: %w", err)
	}

	return nil
}
