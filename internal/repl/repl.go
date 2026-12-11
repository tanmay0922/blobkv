// Package repl implements asynchronous primary → replica replication.
//
// A replica connects to its primary and sends REPLSYNC. From then on the
// connection only flows one way, primary to replica, as ordinary RESP
// commands:
//
//	RFLUSH                                   start of a full sync: delete everything
//	RSET key enc size expires-at keepttl v   (snapshot rows, then live SETs)
//	RSYNCED                                  snapshot finished; live writes follow
//	RSET / RDEL key... / REXPIREAT key t / RPERSIST key
//	RPING                                    heartbeat, once a second
//
// Values are sent exactly as the primary stores them (usually zstd), so a
// replica receives ~5× fewer bytes and never compresses anything itself.
//
// Every (re)connection is a full sync: there is no partial resync from a
// backlog. Writes are acknowledged by the primary before replicas have
// them, so a primary that dies can lose its last writes; replicas are for
// read scaling and manual failover, not for zero data loss.
package repl

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/tanmay0922/blobkv/internal/resp"
	"github.com/tanmay0922/blobkv/internal/store"
)

// SyncCommand is what a replica sends to start replication.
const SyncCommand = "REPLSYNC"

const (
	cmdFlush    = "RFLUSH"
	cmdSynced   = "RSYNCED"
	cmdSet      = "RSET"
	cmdDel      = "RDEL"
	cmdExpireAt = "REXPIREAT"
	cmdPersist  = "RPERSIST"
	cmdPing     = "RPING"

	heartbeat   = time.Second
	readTimeout = 5 * heartbeat // no traffic for this long: the link is dead

	// BufferLimit is how many bytes of writes may wait for one replica.
	// A replica further behind is disconnected and must resync, so a slow
	// replica can never slow the primary down.
	BufferLimit = 256 << 20
)

func itob(n int64) []byte { return strconv.AppendInt(nil, n, 10) }

func writeSet(w *resp.Writer, key string, value []byte, enc, size int, expiresAt int64, keepTTL bool) {
	keep := int64(0)
	if keepTTL {
		keep = 1
	}
	w.Command([]byte(cmdSet), []byte(key), itob(int64(enc)), itob(int64(size)), itob(expiresAt), itob(keep), value)
}

func writeOp(w *resp.Writer, op store.ReplOp) {
	switch op.Kind {
	case store.ReplSet:
		writeSet(w, op.Keys[0], op.Value, op.Enc, op.Size, op.ExpiresAt, op.KeepTTL)
	case store.ReplDel:
		args := [][]byte{[]byte(cmdDel)}
		for _, k := range op.Keys {
			args = append(args, []byte(k))
		}
		w.Command(args...)
	case store.ReplExpireAt:
		w.Command([]byte(cmdExpireAt), []byte(op.Keys[0]), itob(op.ExpiresAt))
	case store.ReplPersist:
		w.Command([]byte(cmdPersist), []byte(op.Keys[0]))
	}
}

// parseOp turns a received command back into a store.ReplOp.
func parseOp(args [][]byte) (store.ReplOp, error) {
	num := func(b []byte) (int64, error) { return strconv.ParseInt(string(b), 10, 64) }
	name := string(args[0])
	bad := fmt.Errorf("malformed %s command", name)
	switch {
	case name == cmdSet && len(args) == 7:
		enc, e1 := num(args[2])
		size, e2 := num(args[3])
		exp, e3 := num(args[4])
		keep, e4 := num(args[5])
		if err := errors.Join(e1, e2, e3, e4); err != nil {
			return store.ReplOp{}, bad
		}
		return store.ReplOp{Kind: store.ReplSet, Keys: []string{string(args[1])}, Value: args[6],
			Enc: int(enc), Size: int(size), ExpiresAt: exp, KeepTTL: keep == 1}, nil
	case name == cmdDel && len(args) >= 2:
		keys := make([]string, len(args)-1)
		for i, a := range args[1:] {
			keys[i] = string(a)
		}
		return store.ReplOp{Kind: store.ReplDel, Keys: keys}, nil
	case name == cmdExpireAt && len(args) == 3:
		at, err := num(args[2])
		if err != nil {
			return store.ReplOp{}, bad
		}
		return store.ReplOp{Kind: store.ReplExpireAt, Keys: []string{string(args[1])}, ExpiresAt: at}, nil
	case name == cmdPersist && len(args) == 2:
		return store.ReplOp{Kind: store.ReplPersist, Keys: []string{string(args[1])}}, nil
	}
	return store.ReplOp{}, bad
}

// Serve runs the primary side of one replica connection: a full snapshot,
// then every later write, until the connection fails, the replica falls
// too far behind, or done is closed.
func Serve(conn net.Conn, w *resp.Writer, st store.Replicable, done <-chan struct{}, log *slog.Logger) error {
	sub, err := st.Subscribe(BufferLimit)
	if err != nil {
		return err
	}
	defer sub.Close()

	start := time.Now()
	w.Command([]byte(cmdFlush))
	rows := 0
	err = sub.Snapshot(func(r store.Row) error {
		writeSet(w, r.Key, r.Value, r.Enc, r.Size, r.ExpiresAt, false)
		rows++
		return nil // bufio flushes by itself as its buffer fills
	})
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	w.Command([]byte(cmdSynced))
	if err := w.Flush(); err != nil {
		return err
	}
	log.Info("replica synced", "replica", conn.RemoteAddr(), "keys", rows, "took", time.Since(start).Round(time.Millisecond))

	ping := time.NewTicker(heartbeat)
	defer ping.Stop()
	for {
		select {
		case ops := <-sub.Ops():
			for _, op := range ops {
				writeOp(w, op)
			}
			sub.Release(ops)
			if len(sub.Ops()) > 0 {
				continue // more waiting: send them in the same network write
			}
		case <-ping.C:
			w.Command([]byte(cmdPing))
		case <-sub.Dropped():
			return errors.New("replica fell too far behind; it will resync")
		case <-done:
			return nil
		}
		conn.SetWriteDeadline(time.Now().Add(readTimeout))
		if err := w.Flush(); err != nil {
			return err
		}
	}
}
