package httptransport

import "net/http"

func RegisterRoutes(
	mux *http.ServeMux,
	sessionHandler *SessionHandler,
) {

	mux.HandleFunc(
		"POST /sessions",
		sessionHandler.CreateSession,
	)
}
