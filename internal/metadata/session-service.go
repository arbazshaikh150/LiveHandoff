package metadata

import (
    "context"
    "errors"
    "fmt"
    "strings"
)

var ErrDuplicateSession = errors.New("duplicate session")
var ErrInvalidSessionID = errors.New("invalid session id")
var ErrProcessFailed = errors.New("failed to create process")

type SessionRepository interface {
    Create(ctx context.Context, sessionID string) (bool, error)
}

// Responsible for communicating with the worker server.
type ProcessCreator interface {
    CreateProcess(ctx context.Context, sessionID string) (bool, error)
}

type SessionService struct {
    repository     SessionRepository
    processCreator ProcessCreator
}

func NewSessionService(
    repository SessionRepository,
    processCreator ProcessCreator,
) *SessionService {

    return &SessionService{
        repository:     repository,
        processCreator: processCreator,
    }
}

func (s *SessionService) CreateSession(
    ctx context.Context,
    sessionID string,
) error {

    // 1. Validate session ID
    if strings.TrimSpace(sessionID) == "" {
        return ErrInvalidSessionID
    }

    // 2. Create session in PostgreSQL
    created, err := s.repository.Create(ctx, sessionID)

    if err != nil {
        return fmt.Errorf("create session: %w", err)
    }

    if !created {
        return ErrDuplicateSession
    }

    // 3. Request worker to create a process
    processCreated, err := s.processCreator.CreateProcess(
        ctx,
        sessionID,
    )

    // 4. Check communication or execution error
    if err != nil {
        return fmt.Errorf("create worker process: %w", err)
    }

    // 5. Check whether worker rejected process creation
    if !processCreated {
        return ErrProcessFailed
    }

    // 6. Successfully completed
    return nil
}