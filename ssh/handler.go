package ssh

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/ancalabrese/roger/bridge"
	"github.com/ancalabrese/roger/otp"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

type SSHHandler struct {
	l          *slog.Logger
	dataTunnel *bridge.Tunnel
	httpAddr   string
}

func NewSSHHandlerFunc(l *slog.Logger, dataTunnel *bridge.Tunnel, httpAddr string) *SSHHandler {
	return &SSHHandler{
		dataTunnel: dataTunnel,
		httpAddr:   httpAddr,
		l:          l,
	}
}

// HandleSSH handles the `send` cmd over SSH.
func (sh *SSHHandler) HandleSSHCopy(sshChan ssh.NewChannel) error {
	if sshChan.ChannelType() != "session" {
		sshChan.Reject(ssh.UnknownChannelType, "unknown channel type")
		return nil
	}

	channel, requests, err := sshChan.Accept()
	if err != nil {
		sh.l.Error("Failed to accept new conn", "err", err)
		return err
	}
	sh.l.Info("SSH session channel accepted")

	go func(in <-chan *ssh.Request) {
		for req := range in {
			switch req.Type {
			case "env":
				// Accept env requests but do nothing with them.
				// Some clients wait for an ACK here.
				req.Reply(true, nil)
			case "subsystem":
				var payload struct{ Name string }
				if err := ssh.Unmarshal(req.Payload, &payload); err == nil && payload.Name == "sftp" {
					req.Reply(true, nil)
					go sh.handleSftp(channel)
				} else {
					sh.l.Warn("Unsupported subsystem", "name", payload.Name)
					req.Reply(false, nil)
				}
			case "exec":
				var payload struct{ Command string }
				if err := ssh.Unmarshal(req.Payload, &payload); err != nil {
					sh.l.Error("Failed to unmarshal exec payload", "err", err)
					req.Reply(false, nil)
					return
				}
				cmd := payload.Command
				sh.l.Debug("New exec request", "command", cmd)

				switch {
				case strings.HasPrefix(cmd, "scp -t"):
					req.Reply(true, nil)
					go sh.handleScp(channel)
				default:
					sh.l.Warn("Rejecting command", "cmd", cmd)
					req.Reply(false, nil)
				}
			default:
				sh.l.Warn("Unsupported request type", "type", req.Type)
				req.Reply(false, nil)
			}
		}
	}(requests)

	return nil
}

func (sh *SSHHandler) handleSftp(channel ssh.Channel) {
	defer channel.Close()

	// NewRequestServer returns an sftp server based on the provided channel and
	// handlers.
	// We're only interested in the FilePut (upload) part for now.
	handler := &sftpHandler{sh: sh, channel: channel}
	server := sftp.NewRequestServer(channel, sftp.Handlers{
		FileGet:  handler,
		FilePut:  handler,
		FileCmd:  handler,
		FileList: handler,
	})
	if err := server.Serve(); err != nil && err != io.EOF {
		sh.l.Error("sftp server completed with error", "err", err)
	}
}

func (sh *SSHHandler) handleScp(channel ssh.Channel) {
	defer channel.Close()

	if _, err := channel.Write([]byte{0}); err != nil {
		sh.l.Error("Failed to send initial ack", "err", err)
		return
	}

	reader := bufio.NewReader(channel)
	for {
		header, err := reader.ReadString('\n')
		if err != nil {
			if err != io.EOF {
				sh.l.Error("Failed to read scp header", "err", err)
			}
			return
		}
		header = strings.TrimSpace(header)
		if header == "" {
			continue
		}

		// Operation that we don't support, but we don't want the client to hang.
		// E: End of Directory
		// T: Timestamp
		if header[0] == 'E' || header[0] == 'T' {
			// Ack to the client but do no action
			channel.Write([]byte{0})
			continue
		}

		// C hader is file copy
		if !strings.HasPrefix(header, "C") {
			sh.l.Warn("Unsupported scp command", "header", header)
			return
		}

		var mode, size int64
		var filename string
		if _, err := fmt.Sscanf(header, "C%o %d %s", &mode, &size, &filename); err != nil {
			sh.l.Error("Failed to parse scp header", "header", header, "err", err)
			return
		}

		filename = filepath.Base(filename)
		sh.l.Info("Bridging file via scp", "name", filename, "size", size)

		reqOTP := otp.GenerateOTP(4)
		pipeWriter, err := sh.dataTunnel.RegisterDownloadRequest(reqOTP)
		if err != nil {
			sh.l.Error("Registering download request failed", "err", err)
			return
		}

		link := fmt.Sprintf("\nDownload %s (size: %s) at: http://%s/%s\n\n", filename, size, sh.httpAddr, reqOTP)
		channel.Stderr().Write([]byte(link))

		// Ack file header
		if _, err := channel.Write([]byte{0}); err != nil {
			sh.l.Error("Failed to send header ack", "err", err)
			pipeWriter.Close()
			return
		}

		// Copy data to bridge
		if _, err := io.CopyN(pipeWriter, reader, size); err != nil {
			sh.l.Error("Failed during data bridge", "err", err)
			pipeWriter.Close()
			return
		}
		pipeWriter.Close()

		// Read trailing null byte from scp protocol
		if _, err := reader.ReadByte(); err != nil {
			sh.l.Error("Failed to read trailing null byte", "err", err)
			return
		}

		// Final ack for this file
		if _, err := channel.Write([]byte{0}); err != nil {
			sh.l.Error("Failed to send final ack", "err", err)
			return
		}

		sh.l.Info("File bridged successfully via scp", "name", filename)
	}
}
