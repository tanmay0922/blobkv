package server

import (
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tanmay0922/blobkv/internal/store"
)

// startServer runs a server on a random free port and returns its address.
func startServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(store.NewMemory(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		srv.Close()
		if err := <-done; err != nil {
			t.Errorf("Serve returned %v", err)
		}
	})
	return ln.Addr().String()
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(5 * time.Second))
	return c
}

// roundTrip sends raw bytes and checks that exactly the expected bytes come back.
func roundTrip(t *testing.T, c net.Conn, send, want string) {
	t.Helper()
	if _, err := io.WriteString(c, send); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("sent %q: reading reply: %v (got so far %q)", send, err, got)
	}
	if string(got) != want {
		t.Fatalf("sent %q: got %q, want %q", send, got, want)
	}
}

func TestCommands(t *testing.T) {
	c := dial(t, startServer(t))

	steps := []struct{ send, want string }{
		{"*1\r\n$4\r\nPING\r\n", "+PONG\r\n"},
		{"*2\r\n$4\r\nPING\r\n$2\r\nhi\r\n", "$2\r\nhi\r\n"},
		{"*2\r\n$4\r\necho\r\n$5\r\nhello\r\n", "$5\r\nhello\r\n"},
		{"*2\r\n$3\r\nGET\r\n$4\r\nname\r\n", "$-1\r\n"},
		{"*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$6\r\ntanmay\r\n", "+OK\r\n"},
		{"*2\r\n$3\r\nGET\r\n$4\r\nname\r\n", "$6\r\ntanmay\r\n"},
		{"*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nnew\r\n", "+OK\r\n"},
		{"*2\r\n$3\r\nGET\r\n$4\r\nname\r\n", "$3\r\nnew\r\n"},
		{"*4\r\n$6\r\nEXISTS\r\n$4\r\nname\r\n$4\r\nname\r\n$4\r\nnope\r\n", ":2\r\n"},
		{"*3\r\n$3\r\nDEL\r\n$4\r\nname\r\n$4\r\nnope\r\n", ":1\r\n"},
		{"*2\r\n$3\r\nGET\r\n$4\r\nname\r\n", "$-1\r\n"},
		{"*2\r\n$7\r\nCOMMAND\r\n$4\r\nDOCS\r\n", "*0\r\n"},
		{"PING\r\n", "+PONG\r\n"}, // inline form
	}
	for _, s := range steps {
		roundTrip(t, c, s.send, s.want)
	}
}

func TestErrors(t *testing.T) {
	c := dial(t, startServer(t))

	roundTrip(t, c, "*1\r\n$4\r\nNOPE\r\n", "-ERR unknown command 'NOPE'\r\n")
	roundTrip(t, c, "*1\r\n$3\r\nGET\r\n", "-ERR wrong number of arguments for 'get' command\r\n")
	roundTrip(t, c, "*4\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n$2\r\nEX\r\n", "-ERR syntax error\r\n")
	roundTrip(t, c, "*3\r\n$4\r\nPING\r\n$1\r\na\r\n$1\r\nb\r\n", "-ERR wrong number of arguments for 'ping' command\r\n")

	// The connection still works after command errors.
	roundTrip(t, c, "PING\r\n", "+PONG\r\n")

	// A protocol error gets a reply, then the server closes the connection.
	roundTrip(t, c, "*1\r\n:5\r\n", "-ERR protocol error: expected '$', got ':'\r\n")
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("expected connection to be closed, got %v", err)
	}
}

func TestPipelining(t *testing.T) {
	c := dial(t, startServer(t))
	roundTrip(t, c,
		"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n*1\r\n$4\r\nPING\r\n",
		"+OK\r\n$1\r\nv\r\n+PONG\r\n")
}

func TestQuit(t *testing.T) {
	c := dial(t, startServer(t))
	roundTrip(t, c, "*1\r\n$4\r\nQUIT\r\n", "+OK\r\n")
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("expected connection to be closed, got %v", err)
	}
}

func TestBinaryValue(t *testing.T) {
	c := dial(t, startServer(t))
	val := "a\x00b\r\nc\xff" // a NUL byte, an embedded CRLF and a non-UTF-8 byte
	n := strconv.Itoa(len(val))
	roundTrip(t, c, "*3\r\n$3\r\nSET\r\n$3\r\nbin\r\n$"+n+"\r\n"+val+"\r\n", "+OK\r\n")
	roundTrip(t, c, "*2\r\n$3\r\nGET\r\n$3\r\nbin\r\n", "$"+n+"\r\n"+val+"\r\n")
}

func TestManyClients(t *testing.T) {
	addr := startServer(t)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := net.Dial("tcp", addr)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			c.SetDeadline(time.Now().Add(5 * time.Second))
			for j := 0; j < 100; j++ {
				io.WriteString(c, "*1\r\n$4\r\nPING\r\n")
				got := make([]byte, 7)
				if _, err := io.ReadFull(c, got); err != nil || string(got) != "+PONG\r\n" {
					t.Errorf("got %q, %v", got, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestCloseDisconnectsClients(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(store.NewMemory(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	go srv.Serve(ln)

	c := dial(t, ln.Addr().String())
	roundTrip(t, c, "PING\r\n", "+PONG\r\n")

	srv.Close()
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("expected connection to be closed, got %v", err)
	}
}
