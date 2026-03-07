package web

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/ancalabrese/roger/bridge"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

// idleTimeoutWriter is a thin wrapper around ResponseWriter and ResponseController.
// The rc timeout is reset on each chunck of data that is sent to the client.
type idleTimeoutWriter struct {
	w  http.ResponseWriter
	rc *http.ResponseController
	t  time.Duration
}

// Write implements the io.Writer interface.
// It resets the write deadline and calls the underlying writer.
func (itw *idleTimeoutWriter) Write(p []byte) (int, error) {
	err := itw.rc.SetWriteDeadline(time.Now().Add(itw.t))
	if err != nil {
		return 0, err
	}
	return itw.w.Write(p)
}

// NewServer return a new instance of http.Server which listens to incoming connections
// to download files.
func NewServer(addr string, port string, t *bridge.Tunnel, l *slog.Logger) *http.Server {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Get("/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := chi.URLParam(r, "id")
		l.Debug("New download request", "file ID", id)
		rc, err := t.Connect(id)
		if err != nil {
			l.Error("Pending file transfer not found", "id", id, "err", err)
			http.Error(w, "invalid download request", http.StatusBadRequest)
			return
		}
		defer rc.Close()

		const idleChunkTimeout = 30 * time.Second

		controller := http.NewResponseController(w)
		writer := &idleTimeoutWriter{
			w:  w,
			rc: controller,
			t:  idleChunkTimeout,
		}

		w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%s", id))

		n, err := io.Copy(writer, rc)
		if err != nil {
			// Don't write an error if the context was canceled (e.g., client disconnected).
			if r.Context().Err() != nil {
				l.Debug("Client disconnected", "file ID", id)
				return
			}
			l.Error("Failed to copy data over HTTP", "err", err)
			// Can't write an http.Error because the response has already started.
			return
		}

		l.Debug("Finished copying", "written", n)
	})

	return &http.Server{
		Addr:         addr + ":" + port,
		Handler:      r,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 0, // Set to 0 as timeout is handled dynamically during writes.
		IdleTimeout:  120 * time.Second,
	}
}
