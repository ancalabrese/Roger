// Package bridge contains the logic to bridge the data upload with the download
// request.
package bridge

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
)

// Tunnel manages the active pipes between SSH and HTTP.
type Tunnel struct {
	mu sync.Mutex // Guard access to pending map.
	// pendingPipes is a map of ID to PipeReader.
	pendingPipes map[string]*io.PipeReader
}

func NewTunnel() *Tunnel {
	return &Tunnel{
		pendingPipes: make(map[string]*io.PipeReader),
	}
}

// RegisterDownloadRequest creates a pipe.
// It returns the Writer (for SSH to write to) and stores the Reader
// for the consumer to pick up later.
func (t *Tunnel) RegisterDownloadRequest(id string) (*io.PipeWriter, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.pendingPipes[id]; ok { // If item is found
		return nil, fmt.Errorf("ID %s is already taken", id)
	}

	pr, pw := io.Pipe()
	t.pendingPipes[id] = pr

	return pw, nil
}

// Connect retrieves the reader for the given ID essentially binding the caller
// to the pending pipe. It removes the pending pipe from the current cache making each
// pipe single use.
func (t *Tunnel) Connect(id string) (io.ReadCloser, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	pipeReader, ok := t.pendingPipes[id]
	if !ok {
		return nil, fmt.Errorf("Invalid ID %s", id)
	}

	delete(t.pendingPipes, id)

	return pipeReader, nil
}
