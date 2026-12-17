package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"livehandoff/internal/metadata"
	"livehandoff/internal/provisioning"
)

type SessionRegistration struct {
	db               *pgxpool.Pool
	reservationBytes int64 // TODO: MAKING THIS AS NOT A NECESSARY REQUIREMENT
}

func NewSessionRegistration(
	db *pgxpool.Pool,
	reservationBytes int64,
) *SessionRegistration {

	return &SessionRegistration{
		db:               db,
		reservationBytes: reservationBytes,
	}
}

var _ metadata.SessionRepository = (*SessionRegistration)(nil)

func (r *SessionRegistration) Register(
	ctx context.Context,
	id int64,
) error {

	// 1. Validate the configured memory budget.
	if r.reservationBytes <
		provisioning.DefaultRAMBytes {
		return fmt.Errorf(
			"RAM budget cannot be smaller than working memory",
		)
	}

	// 2. Begin a PostgreSQL transaction.
	tx, err := r.db.BeginTx(
		ctx,
		pgx.TxOptions{
			IsoLevel: pgx.ReadCommitted,
		},
	)

	if err != nil {
		return err
	}

	// 3. Ensure unfinished transactions are rolled back.
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			3*time.Second,
		)

		defer cancel()

		_ = tx.Rollback(cleanupCtx)
	}()

	// 4. Atomically claim the session ID.
	insertQuery := `
        INSERT INTO sessions (
            session_id,
            required_ram_bytes,
            reserved_ram_bytes,
            status
        )
        VALUES ($1, $2, $3, 'CREATING')
        ON CONFLICT (session_id) DO NOTHING
        RETURNING session_id
    `

	var insertedID int64
	err = tx.QueryRow(
		ctx,
		insertQuery,
		id,
		provisioning.DefaultRAMBytes,
		r.reservationBytes,
	).Scan(&insertedID)

	if errors.Is(err, pgx.ErrNoRows) {
		return metadata.ErrDuplicateSession
	}

	if err != nil {
		return err
	}

	// 5. Select a worker and reserve capacity.
	reserveQuery := `
        WITH candidate AS (
            SELECT worker_id
            FROM workers
            WHERE status = 'AVAILABLE'
              AND last_heartbeat_at >
                  NOW() - INTERVAL '15 seconds'
              AND allocatable_ram_bytes
                  - allocated_ram_bytes >= $1
            ORDER BY
                allocatable_ram_bytes
                    - allocated_ram_bytes DESC,
                worker_id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )

        UPDATE workers w
        SET allocated_ram_bytes =
            w.allocated_ram_bytes + $1
        FROM candidate c
        WHERE w.worker_id = c.worker_id
          AND w.allocatable_ram_bytes
              - w.allocated_ram_bytes >= $1
        RETURNING w.worker_id
    `

	var workerID string
	err = tx.QueryRow(
		ctx,
		reserveQuery,
		r.reservationBytes,
	).Scan(&workerID)

	if errors.Is(err, pgx.ErrNoRows) {
		return metadata.ErrNoCapacity
	}

	if err != nil {
		return err
	}

	// 6. Link the reservation to the session.
	linkQuery := `
        UPDATE sessions
        SET worker_id = $2,
            reservation_held = TRUE,
            updated_at = NOW()
        WHERE session_id = $1
    `

	tag, err := tx.Exec(
		ctx,
		linkQuery,
		id,
		workerID,
	)

	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf(
			"session reservation link missing",
		)
	}

	// 7. Commit every change together.
	err = tx.Commit(ctx)
	if err != nil {
		return fmt.Errorf(
			"registration commit not confirmed; "+
				"query session status before retry: %w",
			err,
		)
	}

	return nil
}
