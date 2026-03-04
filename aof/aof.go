package aof

import (
	"bufio"
	"io"
	"os"
	"sync"
	"time"

	"github.com/anuj-dhakrey/redis-clone/resp"
)

type SyncPolicy int

const (
	SyncAlways SyncPolicy = iota
	SyncEverySec
	SyncNo
)

type AOF struct {
	mu       sync.Mutex
	file     *os.File
	writer   *bufio.Writer
	policy   SyncPolicy
	closeCh  chan struct{}
	filePath string
}

func Open(path string, policy SyncPolicy) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	a := &AOF{
		file:     f,
		writer:   bufio.NewWriter(f),
		policy:   policy,
		closeCh:  make(chan struct{}),
		filePath: path,
	}
	if policy == SyncEverySec {
		go a.periodicSync()
	}
	return a, nil
}

func (a *AOF) Write(v resp.Value) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	data := v.Marshal()
	if _, err := a.writer.Write(data); err != nil {
		return err
	}
	if a.policy == SyncAlways {
		if err := a.writer.Flush(); err != nil {
			return err
		}
		return a.file.Sync()
	}
	return nil
}

func (a *AOF) Replay(handler func(v resp.Value)) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, err := a.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	reader := resp.NewReader(a.file)
	for {
		val, err := reader.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			break
		}
		handler(val)
	}
	if _, err := a.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	return nil
}

func (a *AOF) Close() error {
	close(a.closeCh)
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.writer.Flush(); err != nil {
		return err
	}
	return a.file.Close()
}

func (a *AOF) periodicSync() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-a.closeCh:
			return
		case <-ticker.C:
			a.mu.Lock()
			_ = a.writer.Flush()
			_ = a.file.Sync()
			a.mu.Unlock()
		}
	}
}
