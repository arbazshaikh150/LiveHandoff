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

	httptransport "livehandoff/internal/transport/httpTransport"
)

func RunGateway(ctx context.Context) error {

	// 1. Load configuration.
	cfg, err := config.Load("configs/gateway.yaml")

	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// 2. Initialize database.
	db, err := postgres.NewConnection(
		ctx,
		cfg.Database,
	)

	if err != nil {
		return err
	}

	// 3. Close pool when application exits.
	defer db.Close()
	log.Println("Database connected successfully")

	// 4. Test database connection.
	var version string
	err = db.QueryRow(
		ctx,
		"SELECT version()",
	).Scan(&version)

	if err != nil {
		return err
	}
	log.Println(version)

	// 5. Initialize SessionService and
	//    start Provisioning Manager.
	sessionService, stopProvisioning :=
		StartProvisioning(
			ctx,
			db,
			[]string{"localhost:9092"},
			1,
			96*1024*1024,
		)

	defer stopProvisioning()

	log.Println("Provisioning Manager started")
	// 6. Initialize HTTP handlers.
	sessionHandler := httptransport.NewSessionHandler(
		sessionService,
	)

	// 7. Construct server address.
	addr := net.JoinHostPort(
		cfg.Server.Host,
		strconv.Itoa(cfg.Server.Port),
	)

	// 8. Initialize router.
	mux := http.NewServeMux()

	// 9. Register routes.
	httptransport.RegisterRoutes(
		mux,
		sessionHandler,
	)

	// 10. Initialize HTTP server.
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// 11. Start HTTP server.
	log.Printf(
		"Starting HTTP server on %s",
		addr,
	)

	return runHTTPServer(ctx, server)
}

func runHTTPServer(ctx context.Context, server *http.Server) error {
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve HTTP: %w", err)
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			// Close remaining connections if graceful shutdown times out.
			_ = server.Close()
			<-serverErr
			return fmt.Errorf("shutdown HTTP server: %w", err)
		}

		if err := <-serverErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve HTTP: %w", err)
		}
		return nil
	}
}
