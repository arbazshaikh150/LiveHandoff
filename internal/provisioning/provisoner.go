package provisioning

import (
	"context"
	"fmt"
	"time"
)

type Provisioner struct {
	repo   Repository
	kafka  KafkaManager
	worker WorkerClient
}

func NewProvisioner(
	repo Repository,
	kafka KafkaManager,
	worker WorkerClient,
) *Provisioner {

	return &Provisioner{
		repo:   repo,
		kafka:  kafka,
		worker: worker,
	}
}

func (p *Provisioner) Advance(
	ctx context.Context,
	id int64,
) error {

	// 1. Fetch the latest session state.
	readCtx, cancel := context.WithTimeout(
		ctx,
		3*time.Second,
	)

	session, found, err :=
		p.repo.GetDueSession(readCtx, id)

	cancel()

	if err != nil || !found {
		return err
	}

	// 2. Confirm that a reservation is held.
	if !session.ReservationHeld {
		return fmt.Errorf(
			"session %d: missing RAM reservation",
			id,
		)
	}

	// 3. Create a bounded context for remote calls.
	opCtx, cancelOp := context.WithTimeout(
		ctx,
		10*time.Second,
	)
	kafkaPending := session.KafkaStatus == Pending

	// 4. Execute the required provisioning stage.
	switch {
	case kafkaPending:
		err = p.kafka.EnsureTopic(
			opCtx,
			session.Topic(),
		)

	case session.KafkaStatus == Ready &&
		session.WorkerStatus == Pending:

		// Reverify Kafka readiness.
		// First Kafka topic is being created then only i have to assign the worker to do the task!!
		err = p.kafka.EnsureTopic(
			opCtx,
			session.Topic(),
		)

		if err == nil {
			err = p.worker.EnsureReady(
				opCtx,
				session,
			)
		}

	default:

		err = fmt.Errorf(
			"unexpected state: kafka=%s worker=%s",
			session.KafkaStatus,
			session.WorkerStatus,
		)
	}

	cancelOp()

	// 5. Stop if the application is shutting down.
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// 6. Use a separate context for database writes.
	writeCtx, cancelWrite := context.WithTimeout(
		ctx,
		3*time.Second,
	)

	defer cancelWrite()

	// 7. Record failure and schedule retry.
	if err != nil {
		return p.repo.ScheduleRetry(
			writeCtx,
			session,
			err.Error(),
			RetryDelay(session.RetryCount),
		)
	}

	// 8. Record confirmed Kafka readiness.
	if kafkaPending {
		return p.repo.MarkKafkaReady(
			writeCtx,
			id,
		)
	}

	// 9. Record worker readiness and activate session.
	return p.repo.MarkActive(
		writeCtx,
		id,
	)
}
