// Copyright (c) 2015 Klaus Post, released under MIT License. See LICENSE file.

// Package readahead provides asynchronous read-ahead buffering for io.Reader.
//
// Basic usage:
//
//	r, err := readahead.New(file)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer r.Close()
//	io.Copy(w, r)
//
// This uses defaults: 4 buffers of 1MB each.
//
// Custom configuration:
//
//	r, err := readahead.New(file,
//	    readahead.NumBuffers(8),
//	    readahead.BufferSizeBytes(4<<20),
//	)
//
// The reader automatically preserves io.Closer and io.Seeker capabilities
// of the underlying reader. Close is safe to call concurrently and multiple
// times. Seeking discards buffered data and is not recommended for
// random-access patterns.
//
// Package home: https://github.com/klauspost/readahead
package readahead

import (
	"errors"
	"fmt"
	"io"
	"sync"
)

const (
	defaultNumBuffers      = 4
	defaultBufferSizeBytes = 1 << 20 // 1 MB
)

// Option configures a readahead reader.
type Option func(*config)

// config holds the configuration for a readahead reader.
type config struct {
	numBuffers      int
	bufferSizeBytes int
	customBuffers   [][]byte
}

// validate returns an error if the configuration is invalid.
func (c *config) validate() error {
	if len(c.customBuffers) > 0 {
		// Custom buffers mode
		if len(c.customBuffers[0]) == 0 {
			return errors.New("readahead: zero-size buffer")
		}
		sz := len(c.customBuffers[0])
		for i, buf := range c.customBuffers[1:] {
			if len(buf) != sz {
				return fmt.Errorf("readahead: buffer %d has size %d, expected %d", i+1, len(buf), sz)
			}
		}
		return nil
	}

	if c.numBuffers <= 0 {
		return fmt.Errorf("readahead: invalid number of buffers: %d", c.numBuffers)
	}
	if c.bufferSizeBytes <= 0 {
		return fmt.Errorf("readahead: invalid buffer size: %d bytes", c.bufferSizeBytes)
	}
	return nil
}

// NumBuffers returns an Option that sets the number of readahead buffers.
// The default is 4. More buffers use more memory but provide smoother
// readahead for bursty readers.
func NumBuffers(n int) Option {
	return func(c *config) {
		c.numBuffers = n
	}
}

// BufferSizeBytes returns an Option that sets the size of each buffer in bytes.
// The default is 1MB (1<<20). Larger buffers reduce system call overhead
// but increase memory usage.
func BufferSizeBytes(sizeBytes int) Option {
	return func(c *config) {
		c.bufferSizeBytes = sizeBytes
	}
}

// CustomBuffers returns an Option that provides pre-allocated buffers.
// All buffers must be the same size. Buffers can be reused after Close.
// When this option is used, NumBuffers and BufferSizeBytes options are ignored.
func CustomBuffers(buffers [][]byte) Option {
	return func(c *config) {
		c.customBuffers = buffers
	}
}

type seekable struct {
	*reader
}

type ReadSeekCloser interface {
	io.ReadCloser
	io.Seeker
}

type reader struct {
	in        io.Reader     // Input reader
	closer    io.Closer     // Optional closer
	ready     chan *buffer  // Buffers ready to be handed to the reader
	reuse     chan *buffer  // Buffers to reuse for input reading
	exit      chan struct{} // Closes when finished
	buffers   int           // Number of buffers
	size      int           // Size of each buffer
	err       error         // If an error has occurred it is here
	cur       *buffer       // Current buffer being served
	exited    chan struct{} // Channel is closed been the async reader shuts down
	bufs      [][]byte
	closeOnce sync.Once     // Ensures Close is called only once
	closeErr  error         // Error from closing the underlying reader
}

// New wraps rd with asynchronous readahead buffering.
//
// Reading begins immediately in a background goroutine.
// The returned io.ReadCloser must be closed to release resources.
//
// If rd implements io.Closer, Close closes both the readahead reader and rd.
// If rd implements io.Seeker, the returned reader also implements io.Seeker.
//
// Without options, uses defaults (4 buffers of 1MB each):
//
//	r, err := readahead.New(file)
//
// With options:
//
//	r, err := readahead.New(file,
//	    readahead.NumBuffers(8),
//	    readahead.BufferSizeBytes(4<<20),
//	)
func New(rd io.Reader, options ...Option) (io.ReadCloser, error) {
	if rd == nil {
		return nil, errors.New("readahead: nil reader")
	}

	// Start with defaults
	cfg := config{
		numBuffers:      defaultNumBuffers,
		bufferSizeBytes: defaultBufferSizeBytes,
	}

	// Apply options
	for _, option := range options {
		option(&cfg)
	}

	// Validate after all options applied
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	r := &reader{}

	// Auto-detect and preserve closer
	if rc, ok := rd.(io.Closer); ok {
		r.closer = rc
	}

	// Initialize
	if len(cfg.customBuffers) > 0 {
		r.initBuffers(rd, cfg.customBuffers, len(cfg.customBuffers[0]))
	} else {
		r.init(rd, cfg.numBuffers, cfg.bufferSizeBytes)
	}

	// Return seekable wrapper if needed
	if _, ok := rd.(io.Seeker); ok {
		return &seekable{r}, nil
	}

	return r, nil
}

// initialize the reader
func (a *reader) init(rd io.Reader, buffers, size int) {
	x := make([]byte, buffers*size)
	bufs := make([][]byte, buffers)
	for i := range bufs {
		bufs[i] = x[i*size : (i+1)*size : (i+1)*size]
	}
	a.initBuffers(rd, bufs, size)
}

// initialize the reader
func (a *reader) initBuffers(rd io.Reader, buffers [][]byte, size int) {
	a.in = rd
	a.ready = make(chan *buffer, len(buffers))
	a.reuse = make(chan *buffer, len(buffers))
	a.exit = make(chan struct{}, 0)
	a.exited = make(chan struct{}, 0)
	a.buffers = len(buffers)
	a.size = size
	a.cur = nil
	a.err = nil
	a.bufs = buffers

	// Create buffers
	for _, buf := range buffers {
		a.reuse <- newBuffer(buf)
	}

	// Start async reader
	go func() {
		// Ensure that when we exit this is signalled.
		defer close(a.exited)
		defer close(a.ready)
		var atEOF bool
		for {
			select {
			case b := <-a.reuse:
				if atEOF {
					// Return delay
					b.err = io.EOF
					b.buf = b.buf[:0]
					b.offset = 0
					a.ready <- b
					return
				}
				err := b.read(a.in)
				// Delay EOF if we have content.
				if err == io.EOF && len(b.buf) > 0 {
					atEOF = true
					err = nil
					b.err = nil
				}
				a.ready <- b
				if err != nil {
					return
				}
			case <-a.exit:
				return
			}
		}
	}()
}

// fill will check if the current buffer is empty and fill it if it is.
// If an error was returned at the end of the current buffer it is returned.
func (a *reader) fill() (err error) {
	if a.cur.isEmpty() {
		if a.cur != nil {
			a.reuse <- a.cur
			a.cur = nil
		}
		b, ok := <-a.ready
		if !ok {
			if a.err == nil {
				a.err = errors.New("readahead: read after Close")
			}
			return a.err
		}
		a.cur = b
	}
	return nil
}

// Read will return the next available data.
func (a *reader) Read(p []byte) (n int, err error) {
	if a.err != nil {
		return 0, a.err
	}
	// Swap buffer and maybe return error
	err = a.fill()
	if err != nil {
		return 0, err
	}

	// Copy what we can
	n = copy(p, a.cur.buffer())
	a.cur.inc(n)

	if a.cur.isEmpty() {
		// Return current, so a fetch can start.
		if a.cur != nil {
			// If at end of buffer, return any error, if present
			a.err = a.cur.err
			a.reuse <- a.cur
			a.cur = nil
		}
		return n, a.err
	}
	return n, nil
}

func (a *seekable) Seek(offset int64, whence int) (res int64, err error) {
	//Not checking the result as seekable receiver guarantees it to be assertable
	seeker, _ := a.in.(io.Seeker)
	//Make sure the async routine is closed
	select {
	case <-a.exited:
	case a.exit <- struct{}{}:
		<-a.exited
	}
	if whence == io.SeekCurrent {
		//If need to seek based on current position, take into consideration the bytes we read but the consumer
		//doesn't know about
		err = nil
		for {
			if err = a.fill(); err == nil && a.cur != nil {
				offset -= int64(len(a.cur.buffer()))
				a.cur.offset = len(a.cur.buf)
			}
			if a.cur == nil {
				break
			}
		}
	}
	//Seek the actual Seeker
	if res, err = seeker.Seek(offset, whence); err == nil {
		//If the seek was successful, reinitalize ourselves (with the new position).
		a.initBuffers(a.in, a.bufs, a.size)
	}
	return
}

// WriteTo writes data to w until there's no more data to write or when an error occurs.
// The return value n is the number of bytes written.
// Any error encountered during the write is also returned.
func (a *reader) WriteTo(w io.Writer) (n int64, err error) {
	if a.err != nil {
		return 0, a.err
	}
	n = 0
	for {
		err = a.fill()
		if err != nil {
			return n, err
		}
		n2, err := w.Write(a.cur.buffer())
		a.cur.inc(n2)
		n += int64(n2)
		if err != nil {
			return n, err
		}
		if a.cur.err != nil {
			// io.Writer should return nil if we are at EOF.
			if a.cur.err == io.EOF {
				a.err = a.cur.err
				return n, nil
			}
			a.err = a.cur.err
			return n, a.cur.err
		}
	}
}

// Close stops the background reader and closes the underlying reader
// if it implements io.Closer. Close is safe to call concurrently and
// multiple times.
func (a *reader) Close() (err error) {
	a.closeOnce.Do(func() {
		// Signal the background goroutine to stop
		select {
		case <-a.exited:
		case a.exit <- struct{}{}:
			<-a.exited
		}

		// Close the underlying reader if present
		if a.closer != nil {
			a.closeErr = a.closer.Close()
		}

		// Mark as closed for any subsequent Read calls
		a.err = errors.New("readahead: read after Close")
	})
	return a.closeErr
}

// Internal buffer representing a single read.
// If an error is present, it must be returned
// once all buffer content has been served.
type buffer struct {
	buf    []byte
	err    error
	offset int
	size   int
}

func newBuffer(buf []byte) *buffer {
	return &buffer{buf: buf, err: nil, size: len(buf)}
}

// isEmpty returns true is offset is at end of
// buffer, or if the buffer is nil
func (b *buffer) isEmpty() bool {
	if b == nil {
		return true
	}
	if len(b.buf)-b.offset <= 0 {
		return true
	}
	return false
}

// read into start of the buffer from the supplied reader,
// resets the offset and updates the size of the buffer.
// Any error encountered during the read is returned.
func (b *buffer) read(rd io.Reader) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic reading: %v", r)
			b.err = err
		}
	}()

	var n int
	buf := b.buf[0:b.size]
	for n < b.size {
		n2, err := rd.Read(buf)
		n += n2
		if err != nil {
			b.err = err
			break
		}
		buf = buf[n2:]
	}
	b.buf = b.buf[0:n]
	b.offset = 0
	return b.err
}

// Return the buffer at current offset
func (b *buffer) buffer() []byte {
	return b.buf[b.offset:]
}

// inc will increment the read offset
func (b *buffer) inc(n int) {
	b.offset += n
}
