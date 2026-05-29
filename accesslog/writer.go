package accesslog

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type DailyFileWriter struct {
	mu       sync.Mutex
	logDir   string
	prefix   string
	file     *os.File
	curDate  string
	buf      chan []byte
	done     chan struct{}
	flushSig chan struct{}
	bufSize  int
}

func NewDailyFileWriter(logDir, prefix string, bufSize int) *DailyFileWriter {
	w := &DailyFileWriter{
		logDir:   logDir,
		prefix:   prefix,
		buf:      make(chan []byte, bufSize),
		done:     make(chan struct{}),
		flushSig: make(chan struct{}, 1),
		bufSize:  bufSize,
	}

	go w.flushLoop()

	return w
}

func (w *DailyFileWriter) Write(p []byte) (int, error) {
	cp := make([]byte, len(p))
	copy(cp, p)

	select {
	case w.buf <- cp:
	default:
	}

	return len(p), nil
}

func (w *DailyFileWriter) Sync() {
	w.flushSig <- struct{}{}
}

func (w *DailyFileWriter) Close() error {
	close(w.done)
	w.Sync()

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file != nil {
		w.file.Sync()
		return w.file.Close()
	}
	return nil
}

func (w *DailyFileWriter) flushLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-w.done:
			w.drainBuffer()
			return
		case <-w.flushSig:
			w.drainBuffer()
		case <-ticker.C:
			w.drainBuffer()
		}
	}
}

func (w *DailyFileWriter) drainBuffer() {
	for {
		select {
		case data := <-w.buf:
			w.writeToFile(data)
		default:
			return
		}
	}
}

func (w *DailyFileWriter) writeToFile(data []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()

	today := time.Now().Format("2006-01-02")

	if w.curDate != today {
		if w.file != nil {
			w.file.Sync()
			w.file.Close()
			w.file = nil
		}
		w.curDate = today
	}

	if w.file == nil {
		if err := os.MkdirAll(w.logDir, 0755); err != nil {
			fmt.Fprintf(os.Stderr, "[AccessLog] failed to create log dir %s: %v\n", w.logDir, err)
			return
		}

		filename := fmt.Sprintf("%s_%s.log", w.prefix, today)
		path := filepath.Join(w.logDir, filename)

		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[AccessLog] failed to open log file %s: %v\n", path, err)
			return
		}
		w.file = f
	}

	w.file.Write(data)
}
