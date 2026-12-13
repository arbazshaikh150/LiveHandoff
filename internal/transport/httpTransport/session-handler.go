package httptransport

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"livehandoff/internal/metadata"
)

type SessionHandler struct {
	service *metadata.SessionService
}

type CreateSessionRequest struct {
	SessionID string `json:"session_id"`
}

func NewSessionHandler(
	service *metadata.SessionService,
) *SessionHandler {

	return &SessionHandler{
		service: service,
	}
}

func (h *SessionHandler) CreateSession(
	w http.ResponseWriter,
	r *http.Request,
) {

	var request CreateSessionRequest

	err := json.NewDecoder(r.Body).Decode(&request)

	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid request",
		})
		return
	}

	err = h.service.CreateSession(
		r.Context(),
		request.SessionID,
	)

	switch {

	case errors.Is(err, metadata.ErrInvalidSessionID):

		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid session id",
		})

	case errors.Is(err, metadata.ErrDuplicateSession):

		writeJSON(w, http.StatusConflict, map[string]string{
			"error": "duplicate session",
		})

	case err != nil:

		log.Printf("Create session failed: %v", err)

		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "internal server error",
		})

	default:

		writeJSON(w, http.StatusCreated, map[string]string{
			"message":    "session created successfully",
			"session_id": request.SessionID,
		})
	}
}

func writeJSON(
	w http.ResponseWriter,
	status int,
	data any,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("write response: %v", err)
	}
}
