package provisioning

import (
	"context"
	"log"
	"sync"
	"time"
)

// Listing the sessions that are not processed noe
type JobRepository interface {
	ListDueSessions(
		ctx context.Context,
		limit int,
	) ([]int64, error)
}

type SessionProcessor interface {
	Advance(
		ctx context.Context,
		sessionID int64,
	) error
}

type Manager struct {
	repo      JobRepository
	processor SessionProcessor

	jobs     chan int64
	wake     chan struct{}
	inFlight sync.Map

	workers  int
	interval time.Duration // After 1 seconds make an api call
}

func NewManager(
	repo JobRepository,
	processor SessionProcessor,
) *Manager {

	return &Manager{
		repo:      repo,
		processor: processor,

		jobs: make(chan int64, 8),
		wake: make(chan struct{}, 1),

		workers:  4,
		interval: time.Second,
	}
}

// This will help me to make sure that the process and kafka creation is working properly or not
func (m *Manager) Run(ctx context.Context) {
	var wg sync.WaitGroup
	// Start a fixed number of workers.
	for i := 0; i < m.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.worker(ctx)
		}()
	}

	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	defer wg.Wait()

	// Recover unfinished sessions immediately
	// when the Gateway starts.
	m.dispatch(ctx)

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			m.dispatch(ctx)

		case <-m.wake:
			m.dispatch(ctx)
		}
	}
}

func (m *Manager) dispatch(ctx context.Context) {
	dbCtx, cancel := context.WithTimeout(
		ctx,
		3*time.Second,
	)
	defer cancel()

	ids, err := m.repo.ListDueSessions(
		dbCtx,
		32,
	)

	if err != nil {
		log.Printf("provisioning scan: %v", err)
		return
	}

	for _, id := range ids {

		if ctx.Err() != nil {
			return
		}

		_, alreadyScheduled := m.inFlight.LoadOrStore(
			id,
			struct{}{},
		)

		if alreadyScheduled {
			continue
		}

		select {
		case m.jobs <- id:
			// Successfully scheduled.

		default:

			// Channel is full.
			m.inFlight.Delete(id)
			return
		}
	}
}

func (m *Manager) worker(ctx context.Context) {

	for {
		select {

		case <-ctx.Done():
			return

		case id := <-m.jobs:
			m.processSession(ctx, id)
		}
	}
}

func (m *Manager) processSession(
	ctx context.Context,
	id int64,
) {

	// Always remove the session from inFlight
	// when this execution attempt finishes.
	defer m.inFlight.Delete(id)

	if ctx.Err() != nil {
		return
	}

	if err := m.processor.Advance(ctx, id); err != nil {
		log.Printf(
			"session %d provisioning error: %v",
			id,
			err,
		)
	}
}
