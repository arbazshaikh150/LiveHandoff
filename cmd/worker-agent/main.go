package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"
)

type sessionProcess struct {
	Command     *exec.Cmd
	OperationID string
	StartedAt   time.Time
}

type agent struct {
	mu        sync.Mutex
	processes map[int64]*sessionProcess
	workerID  string
	ctx       context.Context
	wg        sync.WaitGroup
	stopping  bool
}

type ensureRequest struct {
	SessionID        int64  `json:"session_id"`
	OperationID      string `json:"operation_id"`
	WorkerID         string `json:"worker_id"`
	RequiredRAMBytes int64  `json:"required_ram_bytes"`
	ReservedRAMBytes int64  `json:"reserved_ram_bytes"`
	Topic            string `json:"kafka_topic"`
	Partition        int    `json:"kafka_partition"`
}

type ensureResponse struct {
	SessionID    int64  `json:"session_id"`
	OperationID  string `json:"operation_id"`
	WorkerID     string `json:"worker_id"`
	Status       string `json:"status"`
	ProcessReady bool   `json:"process_ready"`
	PID          int    `json:"pid"`
}

func (a *agent) ensureSession(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid session ID", http.StatusBadRequest)
		return
	}

	var request ensureRequest
	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)

	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if request.SessionID != id ||
		request.WorkerID != a.workerID ||
		request.OperationID == "" {
		http.Error(w, "invalid session request", http.StatusBadRequest)
		return
	}

	a.mu.Lock()

	if a.stopping || a.ctx.Err() != nil {
		a.mu.Unlock()
		http.Error(w, "worker stopping", http.StatusServiceUnavailable)
		return
	}

	process, exists := a.processes[id]
	status := http.StatusOK

	if exists && process.OperationID != request.OperationID {
		a.mu.Unlock()
		http.Error(w, "session belongs to another operation", http.StatusConflict)
		return
	}

	if !exists {
		// Use the worker's lifetime, not the HTTP request's lifetime.
		cmd := exec.CommandContext(
			a.ctx,
			"/app/session-worker",
			"--session-id",
			strconv.FormatInt(id, 10),
		)

		// Child output appears in docker compose logs.
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		if err := cmd.Start(); err != nil {
			a.mu.Unlock()
			log.Printf("start session %d: %v", id, err)
			http.Error(w, "could not start process", http.StatusInternalServerError)
			return
		}

		process = &sessionProcess{
			Command:     cmd,
			OperationID: request.OperationID,
			StartedAt:   time.Now(),
		}
		a.processes[id] = process
		status = http.StatusCreated

		a.wg.Add(1)
		go a.watch(id, process)
	}

	response := ensureResponse{
		SessionID:    id,
		OperationID:  process.OperationID,
		WorkerID:     a.workerID,
		Status:       "RUNNING",
		ProcessReady: true,
		PID:          process.Command.Process.Pid,
	}

	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(response)
}

func (a *agent) watch(id int64, process *sessionProcess) {
	defer a.wg.Done()

	// Wait reaps the child when it exits.
	err := process.Command.Wait()

	a.mu.Lock()
	if a.processes[id] == process {
		delete(a.processes, id)
	}
	a.mu.Unlock()

	log.Printf("session %d exited: %v", id, err)
}

func main() {
	workerID := os.Getenv("WORKER_ID")
	if workerID == "" {
		log.Fatal("WORKER_ID is required")
	}

	addr := os.Getenv("WORKER_HTTP_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	a := &agent{
		processes: make(map[int64]*sessionProcess),
		workerID:  workerID,
		ctx:       ctx,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /sessions/{id}", a.ensureSession)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("%s listening on %s", workerID, addr)
		if err := server.ListenAndServe(); err != nil &&
			err != http.ErrServerClosed {
			log.Printf("HTTP server: %v", err)
			stop()
		}
	}()

	<-ctx.Done()

	a.mu.Lock()
	a.stopping = true
	a.mu.Unlock()

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		_ = server.Close()
	}

	// CommandContext kills children on cancellation; watch reaps them.
	a.wg.Wait()
}
