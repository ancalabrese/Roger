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
	"golang.org/x/crypto/ssh"
)

type SSHHandler struct {
	l          *slog.Logger
	dataTunnel *bridge.Tunnel
}

func NewSSHHandlerFunc(l *slog.Logger, dataTunnel *bridge.Tunnel) *SSHHandler {
	return &SSHHandler{
		dataTunnel: dataTunnel,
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
				go sh.handleSend(channel, cmd, sh.dataTunnel)
			default:
				sh.l.Warn("Rejecting command", "cmd", cmd)
				req.Reply(false, nil)
			}
		}
	}(requests)

	return nil
}

func (sh *SSHHandler) handleSend(channel ssh.Channel, cmd string, t *bridge.Tunnel) {
	defer channel.Close()

	reqOTP := otp.GenerateOTP(4)
	pipeWriter, err := t.RegisterDownloadRequest(reqOTP)
	if err != nil {
		sh.l.Error("Registering download request failed", "err", err)
		return
	}
	defer pipeWriter.Close()

	hn, err := os.Hostname()
	if err != nil {
		sh.l.Error("Failed to get hostname. Defaulting to localhost", "err", err)
		hn = "localhost"
	}
	link := fmt.Sprintf("http://%s.local:8080/%s\n", hn, reqOTP)
	if _, err := io.WriteString(channel, link); err != nil {
		sh.l.Error("Failed to write link to channel", "err", err)
		return
	}

	sh.l.Info("Waiting for web client to connect...", "id", reqOTP)
	io.WriteString(channel, "Waiting for client to dowload...\n")

	if _, err := io.Copy(pipeWriter, channel); err != nil {
		sh.l.Error("Failed during data bridge", "err", err)
		return
	}

	sh.l.Info("Bridge connection closed.", "id", reqOTP)
	io.WriteString(channel, "Done.\n")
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

		if !strings.HasPrefix(header, "C") {
			sh.l.Warn("Unsupported scp command", "header", header)
			return
		}

		var mode, size int64
		var filename string
		fmt.Sscanf(header, "C%o %d %s", &mode, &size, &filename)
		if filename == "" {
			sh.l.Error("Failed to parse scp header", "header", header)
			return
		}

		filename = filepath.Base(filename)
		sh.l.Info("Receiving file via scp", "name", filename, "size", size)

		if _, err := channel.Write([]byte{0}); err != nil {
			sh.l.Error("Failed to send second ack", "err", err)
			return
		}

		if err := os.MkdirAll("uploads", 0755); err != nil {
			sh.l.Error("Failed to create uploads directory", "err", err)
			return
		}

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
	}
}
