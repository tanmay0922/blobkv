package repl

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tanmay0922/blobkv/internal/resp"
	"github.com/tanmay0922/blobkv/internal/store"
)

// Replica keeps a local store in step with a primary. It reconnects on its
// own, and every connection starts with a full sync.
type Replica struct {
	primary string
	st      store.Replicable
	log     *slog.Logger

	stop chan struct{}
	done chan struct{}
	mu   sync.Mutex
	conn net.Conn

	state       atomic.Int32 // linkDown, linkSyncing or linkUp
	applied     atomic.Int64 // writes applied (snapshot rows included)
	fullSyncs   atomic.Int64
	lastContact atomic.Int64 // Unix ms of the last message from the primary
}

const (
	linkDown int32 = iota
	linkSyncing
	linkUp
)

// Start begins replicating from primary (host:port) into st.
func Start(primary string, st store.Replicable, log *slog.Logger) *Replica {
	r := &Replica{primary: primary, st: st, log: log, stop: make(chan struct{}), done: make(chan struct{})}
	go r.run()
	return r
}

// Primary is the address being replicated from.
func (r *Replica) Primary() string { return r.primary }

// Stop disconnects and stops replicating. Data received so far is kept.
func (r *Replica) Stop() {
	close(r.stop)
	r.mu.Lock()
	if r.conn != nil {
		r.conn.Close()
	}
	r.mu.Unlock()
	<-r.done
}

// Status describes the replication link, for INFO.
type Status struct {
	Primary     string
	Link        string // "up", "sync" (full sync running) or "down"
	Applied     int64
	FullSyncs   int64
	LastContact time.Duration // since the last message from the primary
	ApplyErrors int64
}

func (r *Replica) Status() Status {
	link := [...]string{"down", "sync", "up"}[r.state.Load()]
	var since time.Duration
	if t := r.lastContact.Load(); t > 0 {
		since = time.Since(time.UnixMilli(t))
	}
	return Status{Primary: r.primary, Link: link, Applied: r.applied.Load(), FullSyncs: r.fullSyncs.Load(),
		LastContact: since, ApplyErrors: r.st.ApplyErrors()}
}

func (r *Replica) run() {
	defer close(r.done)
	for {
		err := r.syncOnce()
		r.state.Store(linkDown)
		select {
		case <-r.stop:
			return
		default:
		}
		r.log.Warn("replication link down; retrying in 1s", "primary", r.primary, "err", err)
		select {
		case <-r.stop:
			return
		case <-time.After(time.Second):
		}
	}
}

func (r *Replica) syncOnce() error {
	conn, err := net.DialTimeout("tcp", r.primary, 3*time.Second)
	if err != nil {
		return err
	}
	r.mu.Lock()
	select {
	case <-r.stop: // Stop ran while we were dialing
		r.mu.Unlock()
		conn.Close()
		return nil
	default:
	}
	r.conn = conn
	r.mu.Unlock()
	defer conn.Close()

	w := resp.NewWriter(conn)
	w.Command([]byte(SyncCommand))
	if err := w.Flush(); err != nil {
		return err
	}

	rd := resp.NewReader(conn)
	for {
		conn.SetReadDeadline(time.Now().Add(readTimeout))
		args, err := rd.ReadCommand()
		if err != nil {
			return err
		}
		r.lastContact.Store(time.Now().UnixMilli())

		switch name := string(args[0]); {
		case strings.HasPrefix(name, "-"):
			// The primary refused, e.g. it is itself a replica.
			return fmt.Errorf("primary replied: %s", strings.TrimPrefix(joinArgs(args), "-"))
		case name == cmdPing:
		case name == cmdFlush:
			r.state.Store(linkSyncing)
			r.fullSyncs.Add(1)
			if err := r.st.Flush(); err != nil {
				return err
			}
		case name == cmdSynced:
			r.state.Store(linkUp)
			r.log.Info("replication in sync", "primary", r.primary, "writes applied", r.applied.Load())
		default:
			op, err := parseOp(args)
			if err != nil {
				return err
			}
			if err := r.st.Apply(op); err != nil {
				return err
			}
			r.applied.Add(1)
		}
	}
}

// joinArgs rebuilds a line the reader split on spaces (an error reply read
// as an inline command).
func joinArgs(args [][]byte) string {
	parts := make([]string, len(args))
	for i, a := range args {
		parts[i] = string(a)
	}
	return strings.Join(parts, " ")
}

// ErrNotReplicable is returned when the store cannot replicate (the
// in-memory store).
var ErrNotReplicable = errors.New("replication needs the SQLite store")
