package server

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/tanmay0922/blobkv/internal/cluster"
	"github.com/tanmay0922/blobkv/internal/resp"
)

// routeHere checks that every key of a command lives in one slot and that
// this node owns it. If not, it writes the error the client expects and
// returns false:
//
//   - CROSSSLOT: the keys hash to different slots, so they may live on
//     different machines and one node cannot run the command atomically.
//     Clients can use hash tags ({user1}.a, {user1}.b) to keep keys together.
//   - MOVED <slot> <addr>: another node owns the slot. Cluster clients
//     retry there and update their slot map.
func (s *Server) routeHere(w *resp.Writer, args [][]byte, spec keySpec) bool {
	last := spec.last
	if last < 0 {
		last = len(args) - 1
	}
	slot := -1
	for i := spec.first; i <= last && i < len(args); i++ {
		ks := cluster.Slot(string(args[i]))
		if slot >= 0 && ks != slot {
			w.Error("CROSSSLOT Keys in request don't hash to the same slot")
			return false
		}
		slot = ks
	}
	if slot < 0 || s.cluster.Owns(slot) {
		return true
	}
	w.Error(fmt.Sprintf("MOVED %d %s", slot, s.cluster.Owner(slot).Addr))
	return false
}

// CLUSTER SLOTS | NODES | INFO | MYID | KEYSLOT key
func cmdCluster(s *Server, w *resp.Writer, args [][]byte) {
	sub := strings.ToUpper(string(args[1]))
	if sub == "KEYSLOT" { // works with or without cluster mode, like Redis
		if len(args) != 3 {
			w.Error("ERR wrong number of arguments for 'cluster|keyslot' command")
			return
		}
		w.Integer(int64(cluster.Slot(string(args[2]))))
		return
	}
	c := s.cluster
	if c == nil {
		w.Error("ERR This instance has cluster support disabled")
		return
	}

	switch sub {
	case "SLOTS":
		// One entry per slot range: [start, end, [host, port, node-id]].
		// This is how clients learn the whole map in one request.
		w.ArrayHeader(len(c.Nodes))
		for _, n := range c.Nodes {
			host, port := splitAddr(n.Addr)
			w.ArrayHeader(3)
			w.Integer(int64(n.Start))
			w.Integer(int64(n.End))
			w.ArrayHeader(3)
			w.Bulk([]byte(host))
			w.Integer(int64(port))
			w.Bulk([]byte(n.ID))
		}

	case "NODES":
		// The text format redis-cli --cluster and humans read:
		// <id> <host:port@bus-port> <flags> <master> <ping> <pong> <epoch> <state> <slots>
		var b strings.Builder
		for i, n := range c.Nodes {
			flags := "master"
			if i == c.Self {
				flags = "myself,master"
			}
			_, port := splitAddr(n.Addr)
			fmt.Fprintf(&b, "%s %s@%d %s - 0 0 %d connected %d-%d\n",
				n.ID, n.Addr, port+10000, flags, i+1, n.Start, n.End)
		}
		w.Bulk([]byte(b.String()))

	case "INFO":
		w.Bulk([]byte(fmt.Sprintf("cluster_state:ok\r\ncluster_slots_assigned:%d\r\ncluster_slots_ok:%d\r\n"+
			"cluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:%d\r\ncluster_size:%d\r\n"+
			"cluster_current_epoch:%d\r\ncluster_my_epoch:%d\r\n",
			cluster.NumSlots, cluster.NumSlots, len(c.Nodes), len(c.Nodes), len(c.Nodes), c.Self+1)))

	case "MYID":
		w.Bulk([]byte(c.Me().ID))

	default:
		// Includes SHARDS: go-redis asks for it first and falls back to
		// SLOTS when the server answers with an error.
		w.Error(fmt.Sprintf("ERR unknown subcommand '%s'. Try CLUSTER HELP.", args[1]))
	}
}

func cmdOK(s *Server, w *resp.Writer, args [][]byte) {
	w.SimpleString("OK")
}

func splitAddr(addr string) (string, int) {
	host, p, _ := net.SplitHostPort(addr)
	port, _ := strconv.Atoi(p)
	return host, port
}
