// Package cluster splits the keyspace across several blobkv servers using
// the same scheme as Redis Cluster, so cluster-aware Redis clients work with
// blobkv unchanged.
//
// Every key belongs to one of 16,384 "hash slots":
//
//	slot = CRC16(key) mod 16384
//
// Each node owns a fixed range of slots, set in its configuration. A node
// asked about a key in someone else's slot replies
//
//	-MOVED 12182 127.0.0.1:7002
//
// and the client retries there and remembers the mapping. Clients learn the
// whole map up front with CLUSTER SLOTS.
//
// Routing therefore has two levels: the slot picks the machine, then
// ShardOf picks the SQLite file on that machine.
//
// Unlike Redis Cluster there is no gossip, replication or failover: every
// node is started with the same static slot map.
package cluster

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
)

// NumSlots is the number of hash slots, fixed by the Redis Cluster spec.
const NumSlots = 16384

// Node is one server and the slot range it owns.
type Node struct {
	Addr       string // host:port that clients connect to
	Start, End int    // owned slots, inclusive
	ID         string // 40 hex characters, derived from Addr
}

// Config is the cluster's slot map, as seen by one node.
type Config struct {
	Nodes []Node // sorted by Start
	Self  int    // index of this node in Nodes

	owner [NumSlots]int16 // slot -> index into Nodes
}

// Parse reads a slot map like
//
//	127.0.0.1:7001=0-5460,127.0.0.1:7002=5461-10922,127.0.0.1:7003=10923-16383
//
// and finds this node (self, its host:port) in it. The ranges must cover
// every slot exactly once, so no key is ever unowned or owned twice.
func Parse(spec, self string) (*Config, error) {
	c := &Config{Self: -1}
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		addr, rng, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("cluster node %q: want host:port=start-end", part)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("cluster node %q: %w", part, err)
		}
		lo, hi, ok := strings.Cut(rng, "-")
		start, err1 := strconv.Atoi(lo)
		end, err2 := strconv.Atoi(hi)
		if !ok || err1 != nil || err2 != nil || start < 0 || end >= NumSlots || start > end {
			return nil, fmt.Errorf("cluster node %q: bad slot range %q (want start-end within 0-%d)", part, rng, NumSlots-1)
		}
		sum := sha1.Sum([]byte(addr))
		c.Nodes = append(c.Nodes, Node{Addr: addr, Start: start, End: end, ID: hex.EncodeToString(sum[:])})
	}

	slices.SortFunc(c.Nodes, func(a, b Node) int { return a.Start - b.Start })
	next := 0
	for i, n := range c.Nodes {
		if n.Start != next {
			if n.Start < next {
				return nil, fmt.Errorf("cluster: slots %d-%d are owned by more than one node", n.Start, next-1)
			}
			return nil, fmt.Errorf("cluster: slots %d-%d are not owned by any node", next, n.Start-1)
		}
		for s := n.Start; s <= n.End; s++ {
			c.owner[s] = int16(i)
		}
		next = n.End + 1
		if n.Addr == self {
			if c.Self != -1 {
				return nil, fmt.Errorf("cluster: %s is listed twice", self)
			}
			c.Self = i
		}
	}
	if next != NumSlots {
		return nil, fmt.Errorf("cluster: slots %d-%d are not owned by any node", next, NumSlots-1)
	}
	if c.Self == -1 {
		return nil, fmt.Errorf("cluster: this node's address %s is not in the slot map", self)
	}
	return c, nil
}

// Owner returns the node that owns slot.
func (c *Config) Owner(slot int) *Node { return &c.Nodes[c.owner[slot]] }

// Owns reports whether this node owns slot.
func (c *Config) Owns(slot int) bool { return int(c.owner[slot]) == c.Self }

// Me returns this node.
func (c *Config) Me() *Node { return &c.Nodes[c.Self] }

// Slot returns the hash slot of key.
//
// Hash tags: if the key contains "{...}" with at least one character
// between the first "{" and the next "}", only that part is hashed. So
// {user1000}.following and {user1000}.followers share a slot, which lets
// multi-key commands use them together.
func Slot(key string) int {
	if open := strings.IndexByte(key, '{'); open >= 0 {
		if end := strings.IndexByte(key[open+1:], '}'); end > 0 {
			key = key[open+1 : open+1+end]
		}
	}
	return int(crc16(key) % NumSlots)
}

// crc16 is CRC-16/XMODEM (polynomial 0x1021, initial value 0), the variant
// Redis Cluster specifies.
func crc16(s string) uint16 {
	var crc uint16
	for i := 0; i < len(s); i++ {
		crc ^= uint16(s[i]) << 8
		for b := 0; b < 8; b++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}
