package workerclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"livehandoff/internal/provisioning"
)

type Client struct {
	http *http.Client
}

func New(client *http.Client) *Client {
	return &Client{
		http: client,
	}
}

var _ provisioning.WorkerClient = (*Client)(nil)

func (c *Client) EnsureReady(
	ctx context.Context,
	session provisioning.Session,
) error {

	// 1. Construct the worker request.
	payload := struct {
		SessionID        int64  `json:"session_id"`
		OperationID      string `json:"operation_id"`
		WorkerID         string `json:"worker_id"`
		RequiredRAMBytes int64  `json:"required_ram_bytes"`
		ReservedRAMBytes int64  `json:"reserved_ram_bytes"`
		Topic            string `json:"kafka_topic"`
		Partition        int    `json:"kafka_partition"`
	}{
		SessionID:        session.ID,
		OperationID:      session.OperationID(),
		WorkerID:         session.WorkerID,
		RequiredRAMBytes: session.RequiredRAMBytes,
		ReservedRAMBytes: session.ReservedRAMBytes,
		Topic:            session.Topic(),
		Partition:        0, // this is not the count , this is the 0th partition of the kafka topic
	}

	// 2. Convert the request to JSON.
	data, err := json.Marshal(payload)

	if err != nil {
		return err
	}

	// 3. Construct the worker URL.
	url := fmt.Sprintf(
		"%s/sessions/%d",
		strings.TrimRight(session.WorkerURL, "/"),
		session.ID,
	)

	// 4. Create the HTTP request.
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPut,
		url,
		bytes.NewReader(data),
	)

	if err != nil {
		return err
	}
	req.Header.Set(
		"Content-Type",
		"application/json",
	)

	// 5. Execute the HTTP request.
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// 6. Verify HTTP status.
	if resp.StatusCode != http.StatusOK &&
		resp.StatusCode != http.StatusCreated {
		return fmt.Errorf(
			"worker ensure: HTTP %d (not confirmed ready)",
			resp.StatusCode,
		)
	}

	// 7. Decode the worker response.
	var result struct {
		SessionID    int64  `json:"session_id"`
		OperationID  string `json:"operation_id"`
		WorkerID     string `json:"worker_id"`
		Status       string `json:"status"`
		ProcessReady bool   `json:"process_ready"`
	}

	decoder := json.NewDecoder(
		io.LimitReader(resp.Body, 65536),
	)

	if err := decoder.Decode(&result); err != nil {
		return fmt.Errorf(
			"worker response: %w",
			err,
		)
	}

	// 8. Verify that the response refers to our operation.
	if result.SessionID != session.ID ||
		result.OperationID != session.OperationID() ||
		result.WorkerID != session.WorkerID ||
		result.Status != "RUNNING" ||
		!result.ProcessReady {

		return fmt.Errorf(
			"worker has not confirmed expected session and process readiness",
		)
	}
	return nil
}
