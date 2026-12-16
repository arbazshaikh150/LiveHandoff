package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	"livehandoff/internal/config"
	"livehandoff/internal/infrastructure/postgres"
	"livehandoff/internal/metadata"

	httptransport "livehandoff/internal/transport/httpTransport"
)

/* Create a dummy here */
type processCreatorStub struct{}

func (processCreatorStub) CreateProcess(ctx context.Context, sessionID string) (bool, error) {
	// TODO: Request process creation from the worker server.
	return false, nil
}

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

	// 5. Initialize repositories
	sessionRepository := postgres.NewSessionRepository(db)

	// 6. Initialize services
	sessionService := metadata.NewSessionService(
		sessionRepository,
		processCreatorStub{},
	)

	// 7. Initialize handlers
	sessionHandler := httptransport.NewSessionHandler(
		sessionService,
	)

	// TODO: Initialize Kafka

	// 8. Construct server address
	addr := net.JoinHostPort(
		cfg.Server.Host,
		strconv.Itoa(cfg.Server.Port),
	)

	// 9. Initialize router
	mux := http.NewServeMux()

	// 10. Register routes
	httptransport.RegisterRoutes(mux, sessionHandler)

	// 11. Initialize HTTP server
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// 12. Start HTTP server
	log.Printf("Starting HTTP server on %s", addr)

	if err := server.ListenAndServe(); err != nil &&
		!errors.Is(err, http.ErrServerClosed) {

		return fmt.Errorf("start HTTP server: %w", err)
	}

	return nil
}
