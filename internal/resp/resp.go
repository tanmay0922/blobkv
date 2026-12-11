// Package resp implements the parts of RESP (the REdis Serialization
// Protocol) that a server needs: reading client commands and writing replies.
//
// A client sends each command as an array of "bulk strings". For example,
// SET name tanmay travels over the wire as:
//
//	*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$6\r\ntanmay\r\n
//
// "*3" means "an array of 3 items", and each "$N" means "a string of N bytes
// follows". Because every string announces its length up front, values can
// contain any bytes at all, including newlines and binary data.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	// MaxBulkLen caps a single value. Blobs in this project are expected to
	// be at most a few MB; the cap stops a client from making the server
	// allocate a huge buffer just by sending a large length prefix.
	MaxBulkLen = 64 << 20 // 64 MiB

	// MaxArrayLen caps the number of arguments in one command.
	MaxArrayLen = 1 << 20

	// maxLineLen caps header lines and inline commands.
	maxLineLen = 64 << 10 // 64 KiB
)

// ErrProtocol is returned (wrapped) when a client sends malformed input.
// The server replies with an error and closes the connection, like Redis.
var ErrProtocol = errors.New("protocol error")

// Reader reads commands from a client connection.
type Reader struct {
	br *bufio.Reader
}

func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, maxLineLen)}
}

// Buffered reports how many bytes have arrived but not been read yet. The
// server uses it to tell whether more pipelined commands are already waiting.
func (r *Reader) Buffered() int { return r.br.Buffered() }

// ReadCommand reads one command and returns its arguments, e.g.
// [][]byte{"SET", "name", "tanmay"}. It accepts both the normal RESP array
// form and the "inline" form (a plain line like "PING"), which is handy when
// typing commands by hand over telnet or nc.
func (r *Reader) ReadCommand() ([][]byte, error) {
	for {
		first, err := r.br.Peek(1)
		if err != nil {
			return nil, err
		}

		if first[0] != '*' {
			args, err := r.readInline()
			if err != nil {
				return nil, err
			}
			if len(args) == 0 {
				continue // blank line: ignore it, as Redis does
			}
			return args, nil
		}

		r.br.ReadByte() // consume '*'
		n, err := r.readLength()
		if err != nil {
			return nil, err
		}
		if n <= 0 {
			continue // empty or null array: nothing to run
		}
		if n > MaxArrayLen {
			return nil, fmt.Errorf("%w: too many arguments (%d)", ErrProtocol, n)
		}

		args := make([][]byte, 0, n)
		for i := 0; i < n; i++ {
			arg, err := r.readBulk()
			if err != nil {
				return nil, err
			}
			args = append(args, arg)
		}
		return args, nil
	}
}

// readBulk reads one "$N\r\n<N bytes>\r\n" item.
func (r *Reader) readBulk() ([]byte, error) {
	t, err := r.br.ReadByte()
	if err != nil {
		return nil, eofIsUnexpected(err)
	}
	if t != '$' {
		return nil, fmt.Errorf("%w: expected '$', got %q", ErrProtocol, t)
	}
	n, err := r.readLength()
	if err != nil {
		return nil, err
	}
	if n < 0 || n > MaxBulkLen {
		return nil, fmt.Errorf("%w: invalid bulk length %d", ErrProtocol, n)
	}

	buf := make([]byte, n+2) // the data plus its trailing \r\n
	if _, err := io.ReadFull(r.br, buf); err != nil {
		return nil, eofIsUnexpected(err)
	}
	if buf[n] != '\r' || buf[n+1] != '\n' {
		return nil, fmt.Errorf("%w: bulk string not terminated by CRLF", ErrProtocol)
	}
	return buf[:n:n], nil
}

// readLength reads the number on a header line, e.g. the "3" in "*3\r\n".
func (r *Reader) readLength() (int, error) {
	line, err := r.readLine()
	if err != nil {
		return 0, eofIsUnexpected(err)
	}
	n, err := strconv.Atoi(string(line))
	if err != nil {
		return 0, fmt.Errorf("%w: invalid length %q", ErrProtocol, line)
	}
	return n, nil
}

func (r *Reader) readInline() ([][]byte, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	fields := strings.Fields(string(line))
	args := make([][]byte, len(fields))
	for i, f := range fields {
		args[i] = []byte(f)
	}
	return args, nil
}

// readLine returns one line without its trailing \r\n. The returned slice
// points into the read buffer, so callers must use it before reading again.
func (r *Reader) readLine() ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, fmt.Errorf("%w: line too long", ErrProtocol)
		}
		return nil, err
	}
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, nil
}

// eofIsUnexpected turns io.EOF in the middle of a command into
// io.ErrUnexpectedEOF: the client hung up halfway through.
func eofIsUnexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Writer writes replies to a client. Replies are buffered in memory and only
// sent when Flush is called, so several replies can share one network write.
// Write errors are remembered by the underlying bufio.Writer and reported by
// Flush.
type Writer struct {
	bw *bufio.Writer
}

func NewWriter(w io.Writer) *Writer {
	return &Writer{bw: bufio.NewWriter(w)}
}

// SimpleString writes a short status reply such as "+OK\r\n".
func (w *Writer) SimpleString(s string) {
	w.bw.WriteByte('+')
	w.bw.WriteString(oneLine(s))
	w.bw.WriteString("\r\n")
}

// Error writes an error reply such as "-ERR unknown command\r\n".
func (w *Writer) Error(msg string) {
	w.bw.WriteByte('-')
	w.bw.WriteString(oneLine(msg))
	w.bw.WriteString("\r\n")
}

// Integer writes a number reply such as ":2\r\n".
func (w *Writer) Integer(n int64) {
	w.bw.WriteByte(':')
	w.bw.WriteString(strconv.FormatInt(n, 10))
	w.bw.WriteString("\r\n")
}

// Bulk writes a value of any bytes, e.g. "$6\r\ntanmay\r\n".
func (w *Writer) Bulk(b []byte) {
	w.bw.WriteByte('$')
	w.bw.WriteString(strconv.Itoa(len(b)))
	w.bw.WriteString("\r\n")
	w.bw.Write(b)
	w.bw.WriteString("\r\n")
}

// Null writes the "no value" reply that GET sends for a missing key.
func (w *Writer) Null() {
	w.bw.WriteString("$-1\r\n")
}

// ArrayHeader starts an array reply of n items; the caller writes the items.
func (w *Writer) ArrayHeader(n int) {
	w.bw.WriteByte('*')
	w.bw.WriteString(strconv.Itoa(n))
	w.bw.WriteString("\r\n")
}

// Command writes a command in the form clients send: an array of bulk
// strings. Servers use it to send commands to each other (replication).
func (w *Writer) Command(args ...[]byte) {
	w.ArrayHeader(len(args))
	for _, a := range args {
		w.Bulk(a)
	}
}

// Buffered reports how many bytes are waiting to be flushed.
func (w *Writer) Buffered() int { return w.bw.Buffered() }

// Flush sends everything buffered so far to the client.
func (w *Writer) Flush() error {
	return w.bw.Flush()
}

// oneLine keeps simple strings and errors on a single line. They have no
// length prefix, so a stray \r or \n (for example inside an unknown command
// name a client sent us) would break the reply framing.
func oneLine(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' {
			return ' '
		}
		return r
	}, s)
}
