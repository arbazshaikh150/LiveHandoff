package bootstrap

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	kafka "github.com/segmentio/kafka-go"

	kafkaadapter "livehandoff/internal/infrastructure/kafka"

	"livehandoff/internal/infrastructure/postgres"
	"livehandoff/internal/metadata"
	"livehandoff/internal/provisioning"
	"livehandoff/internal/workerclient"
)

func StartProvisioning(
	ctx context.Context,
	db *pgxpool.Pool,
	brokers []string,
	replicationFactor int,
	reservationBytes int64,
) (*metadata.SessionService, func()) {

	// 1. Create the PostgreSQL repository.
	provisionRepo :=
		postgres.NewProvisioningRepository(db)

	// 2. Initialize the Kafka transport.
	transport := &kafka.Transport{}
	kafkaClient := &kafka.Client{
		Addr:      kafka.TCP(brokers...),
		Transport: transport,
		Timeout:   10 * time.Second,
	}

	topicManager :=
		kafkaadapter.NewTopicManager(
			kafkaClient,
			replicationFactor,
		)

	// 3. Initialize the HTTP worker client.
	httpClient := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(
			req *http.Request,
			via []*http.Request,
		) error {
			return http.ErrUseLastResponse
		},
	}
	workers := workerclient.New(httpClient)

	// 4. Create the provisioner.
	provisioner := provisioning.NewProvisioner(
		provisionRepo,
		topicManager,
		workers,
	)

	// 5. Create the Provisioning Manager.
	manager := provisioning.NewManager(
		provisionRepo,
		provisioner,
	)

	// 6. Create an application-level child context.
	managerCtx, cancel :=
		context.WithCancel(ctx)

	done := make(chan struct{})
	// 7. Start the Provisioning Manager.
	go func() {
		defer close(done)
		manager.Run(managerCtx)
	}()

	// 8. Initialize the session registration repository.

	sessionRepo :=
		postgres.NewSessionRegistration(
			db,
			reservationBytes,
		)

	// 9. Initialize the SessionService.
	sessionService :=
		metadata.NewSessionService(
			sessionRepo,
			manager,
		)

	// 10. Define a graceful shutdown function.
	stop := func() {
		cancel()
		<-done
		transport.CloseIdleConnections()
		httpClient.CloseIdleConnections()
	}

	return sessionService, stop
}
