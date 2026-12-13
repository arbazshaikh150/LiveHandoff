package postgres

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"livehandoff/internal/config"
)

func NewConnection(
	ctx context.Context,
	cfg config.DatabaseConfig,
) (*pgxpool.Pool, error) {

	// 1. Construct connection URL
	dsn := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, cfg.Password),
		Host: net.JoinHostPort(
			cfg.Host, strconv.Itoa(cfg.Port),
		),
		Path: "/" + cfg.Name,
	}

	// This adds the query params after the URl
	query := dsn.Query()
	query.Set("sslmode", cfg.SSLMode)
	dsn.RawQuery = query.Encode()

	// 2. Parse database configuration
	poolConfig, err := pgxpool.ParseConfig(dsn.String())
	if err != nil {
		return nil, err
	}

	// 3. Configure connection pool
	poolConfig.MaxConns = cfg.MaxConnections
	poolConfig.MinConns = cfg.MinConnections
	poolConfig.MaxConnLifetime = time.Hour
	poolConfig.MaxConnIdleTime = 15 * time.Minute
	poolConfig.ConnConfig.ConnectTimeout = 5 * time.Second

	// 4. Create connection pool
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, err
	}

	// 5. Verify database connectivity
	pingCtx, cancel := context.WithTimeout(
		ctx, 5*time.Second,
	)
	defer cancel()

	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf(
			"database connection failed: %w", err,
		)
	}

	return pool, nil
}
