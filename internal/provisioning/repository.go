package provisioning

import (
    "context"
    "time"
)

type Repository interface {

    GetDueSession(
        ctx context.Context,
        id int64,
    ) (Session, bool, error)

    MarkKafkaReady(
        ctx context.Context,
        id int64,
    ) error

    MarkActive(
        ctx context.Context,
        id int64,
    ) error

    ScheduleRetry(
        ctx context.Context,
        session Session,
        reason string,
        delay time.Duration,
    ) error
}