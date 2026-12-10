package server

import (
	"fmt"
	"strings"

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
}

var commands = map[string]command{
	"PING":    {-1, cmdPing},
	"ECHO":    {2, cmdEcho},
	"SET":     {-3, cmdSet},
	"GET":     {2, cmdGet},
	"DEL":     {-2, cmdDel},
	"EXISTS":  {-2, cmdExists},
	"COMMAND": {-1, cmdCommand},
	"INFO":    {-1, cmdInfo},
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

	cmd.run(s, w, args)
	return false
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

// SET key value: stores the value. Options such as EX (expiry) come in step 6.
func cmdSet(s *Server, w *resp.Writer, args [][]byte) {
	if len(args) > 3 {
		w.Error("ERR syntax error")
		return
	}
	if err := s.store.Set(string(args[1]), args[2]); err != nil {
		s.storeError(w, err)
		return
	}
	w.SimpleString("OK")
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

// COMMAND: redis-cli sends "COMMAND DOCS" when it starts, to power its
// command hints. An empty list tells it we have no docs to offer.
func cmdCommand(s *Server, w *resp.Writer, args [][]byte) {
	w.ArrayHeader(0)
}

// INFO [section]: server statistics as "field:value" lines, like Redis.
func cmdInfo(s *Server, w *resp.Writer, args [][]byte) {
	var b strings.Builder
	b.WriteString("# Server\r\nserver:blobkv\r\n")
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
	}
	w.Bulk([]byte(b.String()))
}

func (s *Server) storeError(w *resp.Writer, err error) {
	s.log.Error("store operation failed", "err", err)
	w.Error("ERR internal storage error")
}

func keys(args [][]byte) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = string(a)
	}
	return out
}
