package provisioning

import (
	"context"
	"log"
	"sync"
	"time"
)

type Manager struct {
	repo      JobRepository
	processor SessionProcessor

	jobs     chan int64
	wake     chan struct{}
	inFlight sync.Map

	workers  int
	interval time.Duration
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

func (m *Manager) Wake() {

	select {
	case m.wake <- struct{}{}:
	default:
		// Notification already pending.
	}
}

func (m *Manager) Run(ctx context.Context) {

	var wg sync.WaitGroup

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

	// Recover unfinished operations on startup.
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
		if ctx.Err() == nil {
			log.Printf(
				"provisioning scan: %v",
				err,
			)
		}
		return
	}

	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		_, exists := m.inFlight.LoadOrStore(
			id,
			struct{}{},
		)
		if exists {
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
			if ctx.Err() != nil {
				m.inFlight.Delete(id)
				return
			}
			m.processSession(ctx, id)
		}
	}
}

func (m *Manager) processSession(
	ctx context.Context,
	id int64,
) {

	defer m.inFlight.Delete(id)
	err := m.processor.Advance(ctx, id)
	if err != nil && ctx.Err() == nil {
		log.Printf(
			"provisioning session %d: %v",
			id,
			err,
		)
	}
}
