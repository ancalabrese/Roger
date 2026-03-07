package filesystem

import (
	"io"
	"os"
	"time"

	"github.com/ancalabrese/roger/ssh/filesystem"
)

// PhantomFolder implements the os.FileInfo interface.
// It's used to return the informaion of a file as if it
// was saved on disk.
type PhantomFolder struct {
	FileName string
}

func (pf *PhantomFolder) Name() string       { return pf.FileName }
func (pf *PhantomFolder) Size() int64        { return 0 }
func (pf *PhantomFolder) Mode() os.FileMode  { return os.ModeDir | 0756 }
func (pf *PhantomFolder) ModTime() time.Time { return time.Now() }
func (pf *PhantomFolder) IsDir() bool        { return true }
func (pf *PhantomFolder) Sys() any           { return nil }

type SFTPLister struct {
	Name string
}

func (f *SFTPLister) ListAt(ls []os.FileInfo, off int64) (int, error) {
	if off > 0 {
		return 0, io.EOF
	}

	// Return a fake directory info for the destination
	ls[0] = &filesystem.PhantomFolder{FileName: f.Name}
	return 1, nil
}
