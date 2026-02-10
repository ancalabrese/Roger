package ssh

import (
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"

	"golang.org/x/crypto/ssh"
)

type Server struct {
	Addr   string
	Logger *slog.Logger

	mu       sync.Mutex
	listener net.Listener
}

func New(addr string, l *slog.Logger) *Server {
	return &Server{
		Addr:   addr,
		Logger: l,
	}
}

// ListenAndServe starts the SSH server. It blocks until the server closes or fails.
func (s *Server) ListenAndServe() error {
	config := &ssh.ServerConfig{
		NoClientAuth: true, // Allow anyone
	}

	// Generate host key
	// TODO: read from a file
	privateKey, err := generateSigner()
	if err != nil {
		return fmt.Errorf("failed to generate host key: %w", err)
	}
	config.AddHostKey(privateKey)

	ln, err := net.Listen("tcp", s.Addr)
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	s.Logger.Info("SSH server started", "addr", s.Addr)

	for {
		nConn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil // Normal shutdown
			}
			s.Logger.Error("Accept error", "err", err)
			continue
		}

		go s.handleConn(nConn, config)
	}
}

// Close stops the server from accepting new connections.
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}

func (s *Server) handleConn(nConn net.Conn, config *ssh.ServerConfig) {
	// Handshake
	_, chans, reqs, err := ssh.NewServerConn(nConn, config)
	if err != nil {
		// Only log if it's not a disconnect during handshake
		if !errors.Is(err, io.EOF) {
			s.Logger.Error("Handshake failed", "err", err)
		}
		return
	}

	// Discard global requests (keepalive, etc)
	go ssh.DiscardRequests(reqs)

	// Handle channels
	for newChannel := range chans {
		if newChannel.ChannelType() != "session" {
			err := newChannel.Reject(ssh.UnknownChannelType, "unknown channel type")
			if err != nil {
				s.Logger.Error("Failed to reject server conn", "err", err)
			}
			continue
		}

		channel, requests, err := newChannel.Accept()
		if err != nil {
			s.Logger.Error("Failed to accept new conn", "err", err)
			continue
		}

		// Accept all exec/shell requests so the pipe works
		go func(in <-chan *ssh.Request) {
			for req := range in {
				req.Reply(true, nil)
			}
		}(requests)

		// Pipe the data
		go func() {
			defer channel.Close()
			// Copy input to stdout (or file)
			_, _ = io.Copy(os.Stdout, channel)
		}()
	}
}

// generateSigner is a helper to generate a host key on startup.
func generateSigner() (ssh.Signer, error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	return ssh.NewSignerFromKey(key)
}
