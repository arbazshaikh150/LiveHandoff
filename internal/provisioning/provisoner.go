package provisioning

import (
	"context"
	"fmt"
	"time"
)

// For creating and managing kafka -> its implementation will be in the kafka folder only
type KafkaManager interface {
	EnsureTopic(
		ctx context.Context,
		topic string,
	) error
}

// For creating and assigning the kafka topic
type WorkerClient interface {
	EnsureReady(
		ctx context.Context,
		session Session,
	) error
}

// The manager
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


// Here Advance is doing 2 calls for making sure that things goes fine for the kafka and the worker
// appropriately
func (p *Provisioner) Advance(
	ctx context.Context,
	sessionID int64,
) error {

	// 1. Fetch the latest session state.
	readCtx, cancelRead := context.WithTimeout(
		ctx, 3*time.Second,
	)

	session, found, err := p.repo.GetDueSession(
		readCtx, sessionID,
	)

	cancelRead()

	if err != nil {
		return err
	}

	if !found {
		return nil
	}

	if !session.ReservationHeld {
		return fmt.Errorf(
			"session %d has no reservation",
			sessionID,
		)
	}

	// 2. Give the remote operation a deadline.
	opCtx, cancelOp := context.WithTimeout(
		ctx, 10*time.Second,
	)
	defer cancelOp()

	// 3. Perform only the unfinished step.
	kafkaPending := session.KafkaStatus != "READY"
	retryTimes := session.RetryCount

	if kafkaPending {

		topic := fmt.Sprintf(
			"livehandoff-%d",
			session.ID,
		)

		err = p.kafka.EnsureTopic(
			opCtx,
			topic,
		)

	} else {

		err = p.worker.EnsureReady(
			opCtx,
			session,
		)
	}

	// 4. Use a fresh context for recording progress.
	writeCtx, cancelWrite := context.WithTimeout(
		ctx, 3*time.Second,
	)
	defer cancelWrite()

	// 5. Schedule retry if the operation failed.
	if err != nil {

		if retryTimes > 5{
			return err
		}

		// Here i am trying to make sure that the retry is being done properly
		// also in schedule retry i have to make sure
		return p.repo.ScheduleRetry(
			writeCtx,
			session,
			err.Error(),
			5*time.Second,
		)
	}

	// 6. Persist confirmed success.
	if kafkaPending {
		return p.repo.MarkKafkaReady(
			writeCtx,
			session.ID,
		)
	}

	return p.repo.MarkActive(
		writeCtx,
		session.ID,
	)
}
