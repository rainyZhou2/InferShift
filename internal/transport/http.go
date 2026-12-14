package transport

import (
	"errors"
	"io"
	"mime"
	"net/http"

	"infershift/internal/model"
	"infershift/internal/store"
)

func Body(w http.ResponseWriter, r *http.Request, dst any) error {
	return LimitedBody(w, r, dst, 1<<20)
}
func LimitedBody(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return model.Fail(400, "invalid-content-type")
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBytes))
	if err != nil || model.Decode(raw, dst) != nil {
		return model.Fail(400, "invalid-body")
	}
	return nil
}

func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(model.Canonical(v))
}

func Error(w http.ResponseWriter, id string, err error) {
	var fault *model.Fault
	if !errors.As(err, &fault) {
		fault = &model.Fault{Status: 503, Code: "unavailable", Retryable: true}
		if errors.Is(err, store.Missing) {
			fault = &model.Fault{Status: 404, Code: "not-found"}
		}
	}
	if !model.ID.MatchString(id) {
		id = model.NewID()
	}
	result := *fault
	result.RequestID = id
	if result.Retryable {
		w.Header().Set("Retry-After", "1")
	}
	JSON(w, result.Status, result)
}
