package server

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/tanmay0922/blobkv/internal/resp"
	"github.com/tanmay0922/blobkv/internal/store"
)

// command describes one supported command.
type command struct {
	// arity follows Redis's convention and counts the command name itself:
	// a positive number means exactly that many arguments, a negative number
	// means at least that many. GET key is 2; DEL key [key ...] is -2.
	arity int
	run   func(s *Server, w *resp.Writer, args [][]byte)
	// keys says which arguments are keys, for cluster routing.
	keys keySpec
	// write marks commands that change data; replicas refuse them.
	write bool
}

// keySpec: arguments first..last are keys (last -1 = through the end);
// first 0 means the command has no keys.
type keySpec struct{ first, last int }

var (
	noKeys   = keySpec{}
	firstKey = keySpec{1, 1}
	allKeys  = keySpec{1, -1}
)

var commands = map[string]command{
	"PING":    {-1, cmdPing, noKeys, false},
	"ECHO":    {2, cmdEcho, noKeys, false},
	"SET":     {-3, cmdSet, firstKey, true},
	"SETEX":   {4, cmdSetEx(1000), firstKey, true},
	"PSETEX":  {4, cmdSetEx(1), firstKey, true},
	"GET":     {2, cmdGet, firstKey, false},
	"DEL":     {-2, cmdDel, allKeys, true},
	"EXISTS":  {-2, cmdExists, allKeys, false},
	"EXPIRE":  {-3, cmdExpire(1000, false), firstKey, true},
	"PEXPIRE": {-3, cmdExpire(1, false), firstKey, true},
	// EXPIREAT/PEXPIREAT take an absolute Unix time instead of a duration.
	"EXPIREAT":  {-3, cmdExpire(1000, true), firstKey, true},
	"PEXPIREAT": {-3, cmdExpire(1, true), firstKey, true},
	"TTL":       {2, cmdTTL(1000), firstKey, false},
	"PTTL":      {2, cmdTTL(1), firstKey, false},
	"PERSIST":   {2, cmdPersist, firstKey, true},
	"COMMAND":   {-1, cmdCommand, noKeys, false},
	"INFO":      {-1, cmdInfo, noKeys, false},
	"CLUSTER":   {-2, cmdCluster, noKeys, false},
	// Cluster clients send these to choose replica reads; with no
	// replicas they change nothing.
	"READONLY":  {1, cmdOK, noKeys, false},
	"READWRITE": {1, cmdOK, noKeys, false},
	"REPLICAOF": {3, cmdReplicaOf, noKeys, false},
	"SLAVEOF":   {3, cmdReplicaOf, noKeys, false}, // Redis's older name
}

// dispatch looks up and runs one command. It returns true when the client
// asked to close the connection.
func (s *Server) dispatch(w *resp.Writer, args [][]byte) (quit bool) {
	name := strings.ToUpper(string(args[0]))

	if name == "QUIT" {
		w.SimpleString("OK")
		return true
	}

	cmd, ok := commands[name]
	if !ok {
		w.Error(fmt.Sprintf("ERR unknown command '%s'", args[0]))
		return false
	}
	if (cmd.arity > 0 && len(args) != cmd.arity) || (cmd.arity < 0 && len(args) < -cmd.arity) {
		w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(name)))
		return false
	}
	if cmd.write && s.isReplica() {
		w.Error("READONLY You can't write against a read only replica.")
		return false
	}
	if s.cluster != nil && cmd.keys.first > 0 && !s.routeHere(w, args, cmd.keys) {
		return false
	}

	cmd.run(s, w, args)
	return false
}

// Redis's standard error replies.
const (
	errNotInteger = "ERR value is not an integer or out of range"
	errSyntax     = "ERR syntax error"
)

func errInvalidExpire(cmd string) string {
	return fmt.Sprintf("ERR invalid expire time in '%s' command", cmd)
}

// PING [message]: replies PONG, or echoes the message.
func cmdPing(s *Server, w *resp.Writer, args [][]byte) {
	switch len(args) {
	case 1:
		w.SimpleString("PONG")
	case 2:
		w.Bulk(args[1])
	default:
		w.Error("ERR wrong number of arguments for 'ping' command")
	}
}

// ECHO message: replies with the message.
func cmdEcho(s *Server, w *resp.Writer, args [][]byte) {
	w.Bulk(args[1])
}

// SET key value [EX seconds | PX milliseconds | EXAT unix-seconds |
// PXAT unix-milliseconds | KEEPTTL]
func cmdSet(s *Server, w *resp.Writer, args [][]byte) {
	var opts store.SetOptions
	expirySet := false
	for i := 3; i < len(args); i++ {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "KEEPTTL":
			if expirySet {
				w.Error(errSyntax)
				return
			}
			opts.KeepTTL, expirySet = true, true

		case "EX", "PX", "EXAT", "PXAT":
			if expirySet || i+1 >= len(args) {
				w.Error(errSyntax)
				return
			}
			i++
			n, err := strconv.ParseInt(string(args[i]), 10, 64)
			if err != nil {
				w.Error(errNotInteger)
				return
			}
			unit := int64(1000)
			if opt == "PX" || opt == "PXAT" {
				unit = 1
			}
			at, ok := expiryTime(n, unit, opt == "EXAT" || opt == "PXAT")
			if !ok || n <= 0 {
				w.Error(errInvalidExpire("set"))
				return
			}
			opts.ExpiresAt, expirySet = at, true

		default:
			// NX, XX and GET are not supported yet.
			w.Error(errSyntax)
			return
		}
	}

	if err := s.store.Set(string(args[1]), args[2], opts); err != nil {
		s.storeError(w, err)
		return
	}
	w.SimpleString("OK")
}

// SETEX key seconds value / PSETEX key milliseconds value
func cmdSetEx(unit int64) func(*Server, *resp.Writer, [][]byte) {
	name := "setex"
	if unit == 1 {
		name = "psetex"
	}
	return func(s *Server, w *resp.Writer, args [][]byte) {
		n, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			w.Error(errNotInteger)
			return
		}
		at, ok := expiryTime(n, unit, false)
		if !ok || n <= 0 {
			w.Error(errInvalidExpire(name))
			return
		}
		if err := s.store.Set(string(args[1]), args[3], store.SetOptions{ExpiresAt: at}); err != nil {
			s.storeError(w, err)
			return
		}
		w.SimpleString("OK")
	}
}

// expiryTime turns a SET/EXPIRE argument into an absolute Unix time in
// milliseconds. n is in units of unit milliseconds (1000 for seconds), and
// absolute says whether n is already a point in time rather than a
// duration from now. ok is false if the result would overflow.
func expiryTime(n, unit int64, absolute bool) (at int64, ok bool) {
	if n > math.MaxInt64/unit || n < math.MinInt64/unit {
		return 0, false
	}
	ms := n * unit
	if absolute {
		return ms, true
	}
	now := store.NowMillis()
	if ms > 0 && ms > math.MaxInt64-now {
		return 0, false
	}
	return now + ms, true
}

// GET key: replies with the value, or null if the key does not exist.
func cmdGet(s *Server, w *resp.Writer, args [][]byte) {
	v, ok, err := s.store.Get(string(args[1]))
	if err != nil {
		s.storeError(w, err)
		return
	}
	if !ok {
		w.Null()
		return
	}
	w.Bulk(v)
}

// DEL key [key ...]: replies with how many keys were removed.
func cmdDel(s *Server, w *resp.Writer, args [][]byte) {
	n, err := s.store.Delete(keys(args[1:])...)
	if err != nil {
		s.storeError(w, err)
		return
	}
	w.Integer(int64(n))
}

// EXISTS key [key ...]: replies with how many of the keys exist.
func cmdExists(s *Server, w *resp.Writer, args [][]byte) {
	n, err := s.store.Exists(keys(args[1:])...)
	if err != nil {
		s.storeError(w, err)
		return
	}
	w.Integer(int64(n))
}

// EXPIRE key seconds, PEXPIRE key ms, EXPIREAT key unix-s, PEXPIREAT key unix-ms.
// Replies 1 if the expiry was set, 0 if the key does not exist. A time that
// is not in the future deletes the key, as in Redis.
func cmdExpire(unit int64, absolute bool) func(*Server, *resp.Writer, [][]byte) {
	return func(s *Server, w *resp.Writer, args [][]byte) {
		name := strings.ToLower(string(args[0]))
		n, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			w.Error(errNotInteger)
			return
		}
		if len(args) > 3 {
			// The NX / XX / GT / LT flags are not supported yet.
			w.Error(errSyntax)
			return
		}
		at, ok := expiryTime(n, unit, absolute)
		if !ok {
			w.Error(errInvalidExpire(name))
			return
		}
		set, err := s.store.Expire(string(args[1]), at)
		if err != nil {
			s.storeError(w, err)
			return
		}
		w.Integer(boolInt(set))
	}
}

// TTL key / PTTL key: time left before the key expires, in seconds or
// milliseconds. -1 means the key has no expiry; -2 means it does not exist.
func cmdTTL(unit int64) func(*Server, *resp.Writer, [][]byte) {
	return func(s *Server, w *resp.Writer, args [][]byte) {
		at, ok, err := s.store.ExpiresAt(string(args[1]))
		switch {
		case err != nil:
			s.storeError(w, err)
		case !ok:
			w.Integer(-2)
		case at == 0:
			w.Integer(-1)
		default:
			left := max(at-store.NowMillis(), 0)
			if unit == 1000 {
				left = (left + 500) / 1000 // Redis rounds TTL to the nearest second
			}
			w.Integer(left)
		}
	}
}

// PERSIST key: removes the expiry. Replies 1 if one was removed, else 0.
func cmdPersist(s *Server, w *resp.Writer, args [][]byte) {
	ok, err := s.store.Persist(string(args[1]))
	if err != nil {
		s.storeError(w, err)
		return
	}
	w.Integer(boolInt(ok))
}

// COMMAND: redis-cli sends "COMMAND DOCS" when it starts, to power its
// command hints. An empty list tells it we have no docs to offer.
func cmdCommand(s *Server, w *resp.Writer, args [][]byte) {
	w.ArrayHeader(0)
}

// INFO [section]: server statistics as "field:value" lines, like Redis.
func cmdInfo(s *Server, w *resp.Writer, args [][]byte) {
	var b strings.Builder
	b.WriteString("# Server\r\nserver:blobkv\r\n")
	fmt.Fprintf(&b, "\r\n# Cluster\r\ncluster_enabled:%d\r\n", boolInt(s.cluster != nil))
	s.writeReplicationInfo(&b)
	if st, ok := s.store.(store.Statser); ok {
		stats := st.Stats()
		avgBatch, ratio := 0.0, 0.0
		if stats.WriteBatches > 0 {
			avgBatch = float64(stats.WriteOps) / float64(stats.WriteBatches)
		}
		if stats.BytesStored > 0 {
			ratio = float64(stats.BytesIn) / float64(stats.BytesStored)
		}
		fmt.Fprintf(&b, "\r\n# Writes\r\nwrite_ops:%d\r\nwrite_batches:%d\r\navg_batch_size:%.2f\r\n",
			stats.WriteOps, stats.WriteBatches, avgBatch)
		fmt.Fprintf(&b, "\r\n# Compression\r\nbytes_in:%d\r\nbytes_stored:%d\r\ncompression_ratio:%.2f\r\n",
			stats.BytesIn, stats.BytesStored, ratio)
		fmt.Fprintf(&b, "\r\n# Expiry\r\nexpired_keys:%d\r\n", stats.ExpiredKeys)
		ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
		fmt.Fprintf(&b, "\r\n# Persistence\r\ncommit_p50_ms:%.2f\r\ncommit_p99_ms:%.2f\r\ncommit_max_ms:%.2f\r\n",
			ms(stats.Commit.P50), ms(stats.Commit.P99), ms(stats.Commit.Max))
		fmt.Fprintf(&b, "queue_wait_p50_ms:%.2f\r\nqueue_wait_p99_ms:%.2f\r\nqueue_wait_max_ms:%.2f\r\n",
			ms(stats.QueueWait.P50), ms(stats.QueueWait.P99), ms(stats.QueueWait.Max))
		fmt.Fprintf(&b, "checkpoints:%d\r\nforced_checkpoints:%d\r\ncheckpoint_p99_ms:%.2f\r\ncheckpoint_max_ms:%.2f\r\nwal_bytes:%d\r\n",
			stats.Checkpoints, stats.ForcedCheckpoints, ms(stats.Checkpoint.P99), ms(stats.Checkpoint.Max), stats.WALBytes)
	}
	w.Bulk([]byte(b.String()))
}

func (s *Server) storeError(w *resp.Writer, err error) {
	s.log.Error("store operation failed", "err", err)
	w.Error("ERR internal storage error")
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func keys(args [][]byte) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = string(a)
	}
	return out
}
