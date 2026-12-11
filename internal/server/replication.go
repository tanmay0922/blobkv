package server

import (
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/tanmay0922/blobkv/internal/repl"
	"github.com/tanmay0922/blobkv/internal/resp"
	"github.com/tanmay0922/blobkv/internal/store"
)

// StartReplica makes this server a read-only replica of primary (host:port).
func (s *Server) StartReplica(primary string) error {
	st, ok := s.store.(store.Replicable)
	if !ok {
		return repl.ErrNotReplicable
	}
	s.replMu.Lock()
	defer s.replMu.Unlock()
	if s.replica != nil {
		s.replica.Stop()
	}
	s.replica = repl.Start(primary, st, s.log)
	return nil
}

func (s *Server) isReplica() bool {
	s.replMu.Lock()
	defer s.replMu.Unlock()
	return s.replica != nil
}

// serveReplica streams this server's data to a replica connection.
func (s *Server) serveReplica(conn net.Conn, w *resp.Writer) {
	st, ok := s.store.(store.Replicable)
	if !ok {
		w.Error("ERR " + repl.ErrNotReplicable.Error())
		w.Flush()
		return
	}
	if s.isReplica() {
		// Chained replication is not supported: a replica's own copy is
		// fed asynchronously and would be a moving target to snapshot.
		w.Error("ERR this server is itself a replica; replicate from its primary")
		w.Flush()
		return
	}
	s.replicasServed.Add(1)
	defer s.replicasServed.Add(-1)
	s.log.Info("replica connected", "replica", conn.RemoteAddr())
	err := repl.Serve(conn, w, st, s.stopping, s.log)
	s.log.Info("replica disconnected", "replica", conn.RemoteAddr(), "err", err)
}

// REPLICAOF host port | REPLICAOF NO ONE
func cmdReplicaOf(s *Server, w *resp.Writer, args [][]byte) {
	host, port := string(args[1]), string(args[2])
	if strings.EqualFold(host, "no") && strings.EqualFold(port, "one") {
		s.replMu.Lock()
		if s.replica != nil {
			s.replica.Stop()
			s.replica = nil
			s.log.Info("promoted to primary")
		}
		s.replMu.Unlock()
		w.SimpleString("OK")
		return
	}
	if s.cluster != nil {
		w.Error("ERR REPLICAOF is not supported in cluster mode; start replicas with -replicaof")
		return
	}
	if err := s.StartReplica(net.JoinHostPort(host, port)); err != nil {
		w.Error("ERR " + err.Error())
		return
	}
	w.SimpleString("OK")
}

func (s *Server) writeReplicationInfo(b *strings.Builder) {
	s.replMu.Lock()
	r := s.replica
	s.replMu.Unlock()

	b.WriteString("\r\n# Replication\r\n")
	if r == nil {
		fmt.Fprintf(b, "role:master\r\nconnected_slaves:%d\r\n", s.replicasServed.Load())
		return
	}
	st := r.Status()
	host, port, _ := net.SplitHostPort(st.Primary)
	fmt.Fprintf(b, "role:slave\r\nmaster_host:%s\r\nmaster_port:%s\r\nmaster_link_status:%s\r\n", host, port, st.Link)
	fmt.Fprintf(b, "master_last_io_seconds_ago:%d\r\n", int64(st.LastContact/time.Second))
	fmt.Fprintf(b, "master_sync_in_progress:%d\r\n", boolInt(st.Link == "sync"))
	fmt.Fprintf(b, "repl_writes_applied:%d\r\nrepl_full_syncs:%d\r\nrepl_apply_errors:%d\r\n",
		st.Applied, st.FullSyncs, st.ApplyErrors)
}
