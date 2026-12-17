package provisioning

import (
	"context"
	"time"
)

type JobRepository interface {
	ListDueSessions(
		ctx context.Context,
		limit int,
	) ([]int64, error)
}

type Repository interface {
	JobRepository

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

type SessionProcessor interface {
	Advance(
		ctx context.Context,
		sessionID int64,
	) error
}

type KafkaManager interface {
	EnsureTopic(
		ctx context.Context,
		topic string,
	) error
}

type WorkerClient interface {
	EnsureReady(
		ctx context.Context,
		session Session,
	) error
}
