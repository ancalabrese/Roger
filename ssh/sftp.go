package ssh

import (
	"fmt"
	"io"
	"path/filepath"

	"github.com/ancalabrese/roger/otp"
	"github.com/ancalabrese/roger/ssh/filesystem"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

type sftpHandler struct {
	sh      *SSHHandler
	channel ssh.Channel
}

func (h *sftpHandler) Fileread(r *sftp.Request) (io.ReaderAt, error) {
	return nil, sftp.ErrSshFxOpUnsupported
}

func (h *sftpHandler) Filelist(r *sftp.Request) (sftp.ListerAt, error) {
	if r.Method == "Stat" {
		return &filesystem.SFTPLister{Name: filepath.Base(r.Filepath)}, nil
	}
	return nil, sftp.ErrSshFxOpUnsupported
}

// Handle file command (stat, mkdir, etc.)
func (h *sftpHandler) Filecmd(r *sftp.Request) error {
	switch r.Method {
	case "Stat", "Lstat":
		return nil
	}
	return sftp.ErrSshFxOpUnsupported
}

func (h *sftpHandler) Filewrite(r *sftp.Request) (io.WriterAt, error) {
	filename := filepath.Base(r.Filepath)
	h.sh.l.Info("Bridging file via sftp", "name", filename)

	reqOTP := otp.GenerateOTP(4)
	pipeWriter, err := h.sh.dataTunnel.RegisterDownloadRequest(reqOTP)
	if err != nil {
		h.sh.l.Error("Registering download request failed", "err", err)
		return nil, err
	}

	link := fmt.Sprintf("\nDownload %s at: http://%s/%s\n\n", filename, h.sh.httpAddr, reqOTP)
	h.channel.Stderr().Write([]byte(link))

	// Since SFTP expects a WriterAt, we wrap our pipeWriter.
	// Note: For simple streaming, we might just write sequentially.
	return &sftpWriterAt{pw: pipeWriter, sh: h.sh, name: filename}, nil
}

type sftpWriterAt struct {
	pw   io.WriteCloser
	sh   *SSHHandler
	name string
	off  int64
}

func (sw *sftpWriterAt) WriteAt(p []byte, off int64) (int, error) {
	// Simple sequential write assumption (common for scp-over-sftp)
	if off != sw.off {
		return 0, fmt.Errorf("non-sequential writes not supported")
	}
	n, err := sw.pw.Write(p)
	sw.off += int64(n)
	return n, err
}

func (sw *sftpWriterAt) Close() error {
	sw.sh.l.Info("File bridged successfully via sftp", "name", sw.name)
	return sw.pw.Close()
}
