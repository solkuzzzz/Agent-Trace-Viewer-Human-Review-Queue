package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/solkuzzzz/Agent-Trace-Viewer-Human-Review-Queue/backend/internal/domain"
)

type ErrorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
type Page[T any] struct {
	Items  []T `json:"items"`
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", "Response could not be encoded")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)+1))
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Del("Content-Disposition")
	writeJSON(w, status, ErrorResponse{Code: code, Message: message})
}

func (a *API) storeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound), errors.Is(err, domain.ErrJobNotFound):
		writeError(w, http.StatusNotFound, "not_found", "Resource not found")
	case errors.Is(err, domain.ErrConflict):
		writeError(w, http.StatusConflict, "conflict", "Resource state or identifier conflicts with the request")
	case errors.Is(err, domain.ErrInvalidDecision):
		writeError(w, http.StatusBadRequest, "invalid_decision", "Decision is invalid")
	case errors.Is(err, domain.ErrInvalidFormat):
		writeError(w, http.StatusUnprocessableEntity, "invalid_data", "Import data or format is unsupported")
	case errors.Is(err, ErrUnavailable), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeError(w, http.StatusServiceUnavailable, "unavailable", "A required dependency is unavailable")
	default:
		var pgError *pgconn.PgError
		if errors.As(err, &pgError) {
			switch pgError.Code {
			case "22P02", "22P05", "22003", "22021":
				writeError(w, http.StatusUnprocessableEntity, "invalid_data", "Data cannot be represented in the database")
				return
			}
		}
		var network net.Error
		if errors.As(err, &network) {
			writeError(w, http.StatusServiceUnavailable, "unavailable", "A required dependency is unavailable")
			return
		}
		a.opts.Logger.Error("API operation failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "Internal server error")
	}
}

func query(r *http.Request, allowed ...string) (url.Values, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, err
	}
	for key, entries := range values {
		valid := false
		for _, name := range allowed {
			if key == name {
				valid = true
				break
			}
		}
		if !valid || len(entries) != 1 {
			return nil, errors.New("unsupported or repeated query parameter")
		}
	}
	return values, nil
}

func pagination(values url.Values) (int, int, error) {
	limit, offset := 20, 0
	var err error
	if values.Has("limit") {
		limit, err = strconv.Atoi(values.Get("limit"))
		if err != nil {
			return 0, 0, err
		}
	}
	if values.Has("offset") {
		offset, err = strconv.Atoi(values.Get("offset"))
		if err != nil {
			return 0, 0, err
		}
	}
	if limit < 1 || limit > 100 || offset < 0 {
		return 0, 0, errors.New("invalid pagination")
	}
	return limit, offset, nil
}
