package postgres

import (
    "context"
    "fmt"

    "github.com/jackc/pgx/v5/pgxpool"
)

type SessionRepository struct {
    db *pgxpool.Pool
}

func NewSessionRepository(
    db *pgxpool.Pool,
) *SessionRepository {

    return &SessionRepository{
        db: db,
    }
}

func (r *SessionRepository) Create(
    ctx context.Context,
    sessionID string,
) (bool, error) {

    query := `
        INSERT INTO sessions (session_id)
        VALUES ($1)
        ON CONFLICT (session_id) DO NOTHING
    `

    result, err := r.db.Exec(ctx, query, sessionID)

    if err != nil {
        return false, fmt.Errorf("create session: %w", err)
    }

    return result.RowsAffected() == 1, nil
}