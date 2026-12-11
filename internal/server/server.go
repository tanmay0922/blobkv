// Package server accepts client connections and runs their commands.
package server

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tanmay0922/blobkv/internal/cluster"
	"github.com/tanmay0922/blobkv/internal/repl"
	"github.com/tanmay0922/blobkv/internal/resp"
	"github.com/tanmay0922/blobkv/internal/store"
)

// Server speaks the Redis protocol on top of a Store.
type Server struct {
	store   store.Store
	log     *slog.Logger
	cluster *cluster.Config // nil when not running as part of a cluster

	replMu         sync.Mutex
	replica        *repl.Replica // non-nil while this server is a replica
	replicasServed atomic.Int64  // replicas currently streaming from us
	stopping       chan struct{} // closed by Close

	mu        sync.Mutex
	ln        net.Listener
	conns     map[net.Conn]struct{}
	closing   bool
	closeOnce sync.Once
	wg        sync.WaitGroup // one count per open connection
}

// WithCluster makes the server one node of a cluster: it serves only keys
// in its own slots and redirects clients for the rest. Call before Serve.
func (s *Server) WithCluster(c *cluster.Config) *Server {
	s.cluster = c
	return s
}

func New(st store.Store, log *slog.Logger) *Server {
	return &Server{
		store:    st,
		log:      log,
		conns:    make(map[net.Conn]struct{}),
		stopping: make(chan struct{}),
	}
}

// Serve accepts connections on ln until Close is called. Each connection is
// handled in its own goroutine, so a slow client never blocks the others.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		ln.Close()
		return nil
	}
	s.ln = ln
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil // Close was called
			}
			return err
		}
		if !s.track(conn) {
			conn.Close()
			return nil
		}
		go s.handle(conn)
	}
}

// Close stops accepting connections, closes the open ones and waits for
// their goroutines to finish. It is safe to call more than once.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		close(s.stopping)
		s.replMu.Lock()
		if s.replica != nil {
			s.replica.Stop()
			s.replica = nil
		}
		s.replMu.Unlock()

		s.mu.Lock()
		s.closing = true
		if s.ln != nil {
			s.ln.Close()
		}
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
	})
	s.wg.Wait()
	return nil
}

func (s *Server) track(c net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.conns[c] = struct{}{}
	s.wg.Add(1)
	return true
}

func (s *Server) untrack(c net.Conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
	s.wg.Done()
}

// handle runs the read → execute → reply loop for one client.
func (s *Server) handle(conn net.Conn) {
	defer s.untrack(conn)
	defer conn.Close()

	r := resp.NewReader(conn)
	w := resp.NewWriter(conn)

	for {
		args, err := r.ReadCommand()
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				w.Error("ERR " + err.Error())
				w.Flush()
			} else if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				s.log.Debug("connection read failed", "remote", conn.RemoteAddr(), "err", err)
			}
			return
		}

		if strings.EqualFold(string(args[0]), repl.SyncCommand) {
			// A replica is connecting: this connection now streams data
			// to it until it closes.
			s.serveReplica(conn, w)
			return
		}

		quit := s.dispatch(w, args)

		// Pipelining: a client may send many commands without waiting for
		// replies. If more commands are already buffered, keep the replies
		// in memory and send them together in one network write.
		if quit || r.Buffered() == 0 {
			if err := w.Flush(); err != nil {
				return
			}
		}
		if quit {
			return
		}
	}
}
