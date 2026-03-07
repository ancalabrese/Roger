package ssh

import (
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"

	"github.com/ancalabrese/roger/bridge"
	"golang.org/x/crypto/ssh"
)

type Server struct {
	Addr        string
	dataTunnel  *bridge.Tunnel
	logger      *slog.Logger
	copyHandler *SSHHandler

	mu       sync.Mutex
	listener net.Listener
}

func New(addr string, port string, httpAddr string, t *bridge.Tunnel, l *slog.Logger) *Server {
	return &Server{
		Addr:        addr + ":" + port,
		dataTunnel:  t,
		copyHandler: NewSSHHandlerFunc(l, t, httpAddr),
		logger:      l,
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

	s.logger.Info("SSH server started", "addr", s.Addr)

	for {
		nConn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil // Normal shutdown
			}
			s.logger.Error("Accept error", "err", err)
			continue
		}

		s.logger.Debug("New conn", "conn", nConn)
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
		if !errors.Is(err, io.EOF) && !strings.Contains(err.Error(), "connection reset by peer") {
			s.logger.Error("Handshake failed", "err", err)
		}
		return
	}

	// Discard global requests (keepalive, etc)
	go ssh.DiscardRequests(reqs)

	// Handle separate channels
	for newChannel := range chans {
		s.copyHandler.HandleSSHCopy(newChannel)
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
