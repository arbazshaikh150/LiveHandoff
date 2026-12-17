package metadata

import (
    "context"
    "errors"
    "strconv"
    "strings"
)
var (
    ErrInvalidSessionID =
        errors.New("invalid session id")

    ErrDuplicateSession =
        errors.New("duplicate session")

    ErrNoCapacity =
        errors.New("no eligible worker capacity")
)

type SessionRepository interface {
    Register(
        ctx context.Context,
        sessionID int64,
    ) error
}

type ProvisioningNotifier interface {
    Wake()
}

type SessionService struct {
    repository SessionRepository
    notifier   ProvisioningNotifier
}

func NewSessionService(
    repository SessionRepository,
    notifier ProvisioningNotifier,
) *SessionService {

    return &SessionService{
        repository: repository,
        notifier:   notifier,
    }
}

func (s *SessionService) CreateSession(
    ctx context.Context,
    sessionID string,
) error {

    // 1. Validate the session ID.
    id, err := strconv.ParseInt(
        strings.TrimSpace(sessionID),
        10,
        64,
    )

    if err != nil || id <= 0 {
        return ErrInvalidSessionID
    }

    // 2. Atomically register session and reserve RAM.
    if err := s.repository.Register(
        ctx,
        id,
    ); err != nil {
        return err
    }

    // 3. Notify the Provisioning Manager.
    s.notifier.Wake()

    // 4. The request has been durably accepted.

    return nil
}