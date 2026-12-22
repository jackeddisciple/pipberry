package verifier

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
)

// ReadArchive reads a snapshot from a tar file, gzipped or not.
func ReadArchive(r io.Reader) (Files, error) {
	b := bufio.NewReader(r)
	if magic, err := b.Peek(2); err == nil && bytes.Equal(magic, []byte{0x1f, 0x8b}) {
		z, err := gzip.NewReader(b)
		if err != nil {
			return nil, err
		}
		b = bufio.NewReader(z)
	}
	files, end := Files{}, &ending{r: b}
	for t := tar.NewReader(end); ; {
		h, err := t.Next()
		if errors.Is(err, io.EOF) {
			if !end.marked() {
				return nil, errors.New("the archive is cut off")
			}
			// Gzip only checks its sum at the very end.
			_, err := io.Copy(io.Discard, b)
			return files, err
		}
		if err != nil {
			return nil, err
		}
		switch h.Typeflag {
		case tar.TypeDir, tar.TypeXGlobalHeader:
			continue
		case tar.TypeReg:
		default:
			return nil, fmt.Errorf("%s is not a regular file", h.Name)
		}
		if _, ok := files[h.Name]; ok {
			return nil, fmt.Errorf("%s is in the archive twice", h.Name)
		}
		if files[h.Name], err = io.ReadAll(t); err != nil {
			return nil, err
		}
	}
}

// ending remembers the last bytes read. A tar ends with two blocks of
// zeros, and the reader does not mind when they are missing, which is what
// an archive cut between two files looks like.
type ending struct {
	r    io.Reader
	last []byte
}

const tarEnd = 2 * 512

func (e *ending) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	e.last = append(e.last, p[:n]...)
	e.last = append(e.last[:0], e.last[max(len(e.last)-tarEnd, 0):]...)
	return n, err
}

func (e *ending) marked() bool { return bytes.Equal(e.last, make([]byte, tarEnd)) }
