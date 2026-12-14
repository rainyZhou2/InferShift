package api

import (
	"net/http"

	"infershift/internal/platform"
	"infershift/internal/transport"
)

func (s Server) readiness(w http.ResponseWriter, r *http.Request) {
	v, err := s.Service.Readiness(r.Context(), platform.Identity(r), r.URL.Query().Get("after"))
	if err != nil {
		transport.Error(w, "", err)
		return
	}
	transport.JSON(w, 200, v)
}
