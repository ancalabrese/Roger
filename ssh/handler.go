package ssh

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/crypto/ssh"
)

type SSHHandler struct {
	l *slog.Logger
}

func NewSSHHandlerFunc(l *slog.Logger) *SSHHandler {
	return &SSHHandler{
		l: l,
	}
}

// HandleSSH handles the `send` cmd over SSH.
func (sh *SSHHandler) HandleSSHCopy(sshChan ssh.NewChannel) error {
	sh.l.Debug("HERE")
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
			if req.Type != "exec" {
				sh.l.Warn("Unsupported request, ignoring", "type", req.Type)
				req.Reply(false, nil)
				continue
			}

			var payload struct{ Command string }
			if err := ssh.Unmarshal(req.Payload, &payload); err != nil {
				sh.l.Error("Failed to unmarshal exec payload", "err", err)
				req.Reply(false, nil)
				return
			}
			cmd := payload.Command
			sh.l.Debug("new command", "cmd", cmd)

			switch {
			case strings.HasPrefix(cmd, "scp -t"):
				req.Reply(true, nil)
				go sh.handleScp(channel)
			case strings.HasPrefix(cmd, "send"):
				req.Reply(true, nil)
				go sh.handleSend(channel, cmd)
			default:
				sh.l.Warn("Rejecting command", "cmd", cmd)
				req.Reply(false, nil)
			}
		}
	}(requests)

	return nil
}

func (sh *SSHHandler) handleSend(channel ssh.Channel, cmd string) {
	defer channel.Close()

	// For now, just log the received data to confirm the pipe is working.
	var buf strings.Builder
	_, err := io.Copy(&buf, channel)
	if err != nil {
		sh.l.Error("Failed to read from channel", "err", err)
		return
	}

	sh.l.Info("Received data via send command", "data", buf.String())
}

func (sh *SSHHandler) handleScp(channel ssh.Channel) {
	defer channel.Close()

	// 1. Send initial null byte acknowledgement
	if _, err := channel.Write([]byte{0}); err != nil {
		sh.l.Error("Failed to send initial ack", "err", err)
		return
	}

	reader := bufio.NewReader(channel)
	for {
		// 2. Read SCP header line
		header, err := reader.ReadString('\n')
		if err != nil {
			if err != io.EOF {
				sh.l.Error("Failed to read scp header", "err", err)
			}
			return
		}
		header = strings.TrimSpace(header)

		if !strings.HasPrefix(header, "C") {
			sh.l.Warn("Unsupported scp command", "header", header)
			return
		}

		// 3. Parse header: C<mode> <size> <filename>
		var mode, size int64
		var filename string
		fmt.Sscanf(header, "C%o %d %s", &mode, &size, &filename)
		if filename == "" {
			sh.l.Error("Failed to parse scp header", "header", header)
			return
		}

		filename = filepath.Base(filename)
		sh.l.Info("Receiving file via scp", "name", filename, "size", size)

		// 4. Send second null byte acknowledgement
		if _, err := channel.Write([]byte{0}); err != nil {
			sh.l.Error("Failed to send second ack", "err", err)
			return
		}

		if err := os.MkdirAll("uploads", 0755); err != nil {
			sh.l.Error("Failed to create uploads directory", "err", err)
			return
		}

		// 5. Create file and copy data
		filePath := filepath.Join("uploads", filename)
		file, err := os.Create(filePath)
		if err != nil {
			sh.l.Error("Failed to create file", "path", filePath, "err", err)
			return
		}
		defer file.Close()

		n, err := io.CopyN(file, reader, size)
		if err != nil {
			sh.l.Error("Failed to write file content", "err", err)
			return
		}
		if n != size {
			sh.l.Error("File size mismatch", "expected", size, "got", n)
			return
		}

		// 6. Send final null byte confirmation
		if _, err := channel.Write([]byte{0}); err != nil {
			sh.l.Error("Failed to send final ack", "err", err)
			return
		}

		sh.l.Info("File received successfully via scp", "name", filename)
		return
	}
}
