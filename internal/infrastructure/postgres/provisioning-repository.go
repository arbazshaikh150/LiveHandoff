package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"livehandoff/internal/provisioning"
)

type ProvisioningRepository struct {
	db *pgxpool.Pool
}

func NewProvisioningRepository(
	db *pgxpool.Pool,
) *ProvisioningRepository {
	return &ProvisioningRepository{
		db: db,
	}
}

// Compile-time interface verification.
var _ provisioning.Repository = (*ProvisioningRepository)(nil)

// 1. Discover unfinished sessions.
func (r *ProvisioningRepository) ListDueSessions(
	ctx context.Context,
	limit int,
) ([]int64, error) {

	query := `
        SELECT session_id
        FROM sessions
        WHERE status = 'CREATING'
          AND next_retry_at <= NOW()
          AND reservation_held
        ORDER BY next_retry_at, session_id
        LIMIT $1
    `

	rows, err := r.db.Query(ctx, query, limit)

	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}

	return ids, rows.Err()
}

// 2. Fetch the latest session state.
func (r *ProvisioningRepository) GetDueSession(
	ctx context.Context,
	id int64,
) (provisioning.Session, bool, error) {

	var session provisioning.Session
	query := `
        SELECT
            s.session_id,
            s.worker_id,
            w.worker_url,
            s.required_ram_bytes,
            s.reserved_ram_bytes,
            s.status,
            s.kafka_status,
            s.worker_status,
            s.reservation_held,
            s.retry_count

        FROM sessions s

        JOIN workers w
            ON w.worker_id = s.worker_id

        WHERE s.session_id = $1
          AND s.status = 'CREATING'
          AND s.next_retry_at <= NOW()
          AND s.reservation_held
    `

	err := r.db.QueryRow(ctx, query, id).Scan(
		&session.ID,
		&session.WorkerID,
		&session.WorkerURL,
		&session.RequiredRAMBytes,
		&session.ReservedRAMBytes,
		&session.Status,
		&session.KafkaStatus,
		&session.WorkerStatus,
		&session.ReservationHeld,
		&session.RetryCount,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return session, false, nil
	}

	if err != nil {
		return session, false, err
	}

	return session, true, nil
}

// 3. Persist Kafka readiness.
func (r *ProvisioningRepository) MarkKafkaReady(
	ctx context.Context,
	id int64,
) error {

	query := `
        UPDATE sessions
        SET kafka_status = 'READY',
            retry_count = 0,
            next_retry_at = NOW(),
            last_error = NULL,
            updated_at = NOW()

        WHERE session_id = $1
          AND status = 'CREATING'
          AND kafka_status = 'PENDING'
          AND reservation_held
    `

	tag, err := r.db.Exec(ctx, query, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return r.inspectUnchanged(
			ctx,
			id,
			"mark Kafka ready",
		)
	}

	return nil
}

// 4. Mark worker ready and activate the session.

func (r *ProvisioningRepository) MarkActive(
	ctx context.Context,
	id int64,
) error {

	query := `
        UPDATE sessions
        SET worker_status = 'READY',
            status = 'ACTIVE',
            retry_count = 0,
            last_error = NULL,
            updated_at = NOW()

        WHERE session_id = $1
          AND status = 'CREATING'
          AND kafka_status = 'READY'
          AND worker_status = 'PENDING'
          AND reservation_held
    `

	tag, err := r.db.Exec(ctx, query, id)

	if err != nil {
		return err
	}

	if tag.RowsAffected() == 0 {
		return r.inspectUnchanged(
			ctx,
			id,
			"mark active",
		)
	}

	return nil
}

// 5. Persist retry information.

func (r *ProvisioningRepository) ScheduleRetry(
	ctx context.Context,
	session provisioning.Session,
	reason string,
	delay time.Duration,
) error {

	query := `
        UPDATE sessions
        SET retry_count = retry_count + 1,

            next_retry_at =
                NOW() + (
                    $2::bigint * INTERVAL '1 millisecond'
                ),

            last_error = $3,
            updated_at = NOW()

        WHERE session_id = $1
          AND status = 'CREATING'
          AND kafka_status = $4
          AND worker_status = $5
          AND reservation_held
          AND retry_count = $6
    `

	tag, err := r.db.Exec(
		ctx,
		query,
		session.ID,
		delay.Milliseconds(),
		reason,
		session.KafkaStatus,
		session.WorkerStatus,
		session.RetryCount,
	)

	if err != nil {
		return err
	}

	if tag.RowsAffected() == 0 {
		return r.inspectUnchanged(
			ctx,
			session.ID,
			"schedule retry",
		)
	}

	return nil
}

// 6. Inspect rejected state transitions.
func (r *ProvisioningRepository) inspectUnchanged(
	ctx context.Context,
	id int64,
	operation string,
) error {

	var status string
	var kafkaStatus string
	var workerStatus string

	query := `
        SELECT status, kafka_status, worker_status
        FROM sessions
        WHERE session_id = $1
    `

	err := r.db.QueryRow(ctx, query, id).Scan(
		&status,
		&kafkaStatus,
		&workerStatus,
	)

	if err != nil {
		return fmt.Errorf(
			"%s: reload session: %w",
			operation,
			err,
		)
	}

	return fmt.Errorf(
		"%s skipped for session %d; current state %s/%s/%s",
		operation,
		id,
		status,
		kafkaStatus,
		workerStatus,
	)
}
