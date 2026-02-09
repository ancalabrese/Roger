package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ancalabrese/over/ssh"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

func main() {
	l := slog.New(slog.NewTextHandler(os.Stdout, nil))
	// ctx is the main context, keeps the app running.
	ctx, cancel := context.WithCancel(context.Background())

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Post("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("here is your url"))
	})

	webSrv := &http.Server{
		Addr:         ":3000",
		Handler:      r,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	sshServer := ssh.New(":22", l)

	// Start web server
	go func() {
		l.Info("Starting HTTP server on :3000")
		if err := webSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			l.Error("HTTP Server failed", "err", err)
			cancel() // Kill app on failure
		}
	}()

	// Start SSH server
	go func() {
		if err := sshServer.ListenAndServe(); err != nil {
			l.Error("SSH Server failed", "err", err)
			cancel()
		}
	}()

	// Shutdown signal listener
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)

	// Listen for shutdown signal or server crash
	select {
	case <-sig:
		l.Info("Shutdown signal received")
	case <-ctx.Done():
		l.Info("Context cancelled (server crash)")
	}

	l.Info("Shutting down servers")

	// Create a timeout for the shutdown process
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	var wg sync.WaitGroup

	//Shutdown HTTP server
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := webSrv.Close(); err != nil {
			l.Error("Failed to close web server", "err", err)
		}
	}()

	//Shutdown SSH
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := sshServer.Close(); err != nil {
			l.Error("SSH shutdown error", "err", err)
		}
	}()

	// Wait for servers shutdown or timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		l.Info("Graceful shutdown complete")
	case <-shutdownCtx.Done():
		l.Error("Shutdown timed out, forcing exit")
	}
}
