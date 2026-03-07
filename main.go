package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ancalabrese/roger/bridge"
	"github.com/ancalabrese/roger/ssh"
	"github.com/ancalabrese/roger/web"
)

var sshPort, httpPort string

func init() {
	flag.StringVar(&sshPort, "p", "22", "The port that the SSH server will listen on.")
	flag.StringVar(&httpPort, "w", "8080", "The port that the WEB server will listen on.")
	flag.Parse()

	if strings.HasPrefix(sshPort, ":") {
		sshPort = sshPort[1:]
	}
	if strings.HasPrefix(httpPort, ":") {
		httpPort = httpPort[1:]
	}
}

func main() {
	l := slog.New(slog.NewTextHandler(os.Stdout, nil))
	// ctx is the main context, keeps the app running.
	ctx, cancelAppCtx := context.WithCancel(context.Background())
	l.Debug("ports", "ssh", sshPort, "web", httpPort)
	tunnel := bridge.NewTunnel()
	webSrv := web.NewServer("", httpPort, tunnel, l)
	sshServer := ssh.New("", sshPort, httpPort, tunnel, l)

	// Start web server
	go func() {
		l.Info("Starting HTTP server", "addr", webSrv.Addr)
		if err := webSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			l.Error("HTTP Server failed", "err", err)
			cancelAppCtx() // Kill app on failure
		}
	}()

	// Start SSH server
	go func() {
		if err := sshServer.ListenAndServe(); err != nil {
			l.Error("SSH Server failed", "err", err)
			cancelAppCtx()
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
