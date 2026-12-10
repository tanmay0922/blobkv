package server

import (
	"bufio"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

// cmd encodes a command as a RESP array.
func cmd(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

// readInt sends a command and reads an integer reply (":N\r\n").
func readInt(t *testing.T, rw *bufio.ReadWriter, args ...string) int64 {
	t.Helper()
	rw.WriteString(cmd(args...))
	rw.Flush()
	line, err := rw.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(line, ":") {
		t.Fatalf("%v: expected an integer reply, got %q", args, line)
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(line[1:]), 10, 64)
	return n
}

func TestTTLCommands(t *testing.T) {
	c := dial(t, startServer(t))
	rw := bufio.NewReadWriter(bufio.NewReader(c), bufio.NewWriter(c))

	// Missing key, key without expiry.
	if n := readInt(t, rw, "TTL", "nope"); n != -2 {
		t.Fatalf("TTL missing = %d, want -2", n)
	}
	roundTrip(t, c, cmd("SET", "k", "v"), "+OK\r\n")
	if n := readInt(t, rw, "TTL", "k"); n != -1 {
		t.Fatalf("TTL no-expiry = %d, want -1", n)
	}

	// SET EX / PX / EXAT / PXAT.
	roundTrip(t, c, cmd("SET", "k", "v", "EX", "100"), "+OK\r\n")
	if n := readInt(t, rw, "TTL", "k"); n != 100 {
		t.Fatalf("TTL after EX 100 = %d", n)
	}
	if n := readInt(t, rw, "PTTL", "k"); n < 99_000 || n > 100_000 {
		t.Fatalf("PTTL after EX 100 = %d", n)
	}
	roundTrip(t, c, cmd("SET", "k", "v", "px", "5000"), "+OK\r\n")
	if n := readInt(t, rw, "TTL", "k"); n != 5 {
		t.Fatalf("TTL after PX 5000 = %d", n)
	}
	at := time.Now().Unix() + 300
	roundTrip(t, c, cmd("SET", "k", "v", "EXAT", strconv.FormatInt(at, 10)), "+OK\r\n")
	if n := readInt(t, rw, "TTL", "k"); n < 299 || n > 300 {
		t.Fatalf("TTL after EXAT +300s = %d", n)
	}

	// KEEPTTL keeps it; a plain SET clears it.
	roundTrip(t, c, cmd("SET", "k", "v2", "KEEPTTL"), "+OK\r\n")
	if n := readInt(t, rw, "TTL", "k"); n < 299 {
		t.Fatalf("TTL after KEEPTTL = %d", n)
	}
	roundTrip(t, c, cmd("SET", "k", "v3"), "+OK\r\n")
	if n := readInt(t, rw, "TTL", "k"); n != -1 {
		t.Fatalf("TTL after plain SET = %d", n)
	}

	// SETEX / PSETEX.
	roundTrip(t, c, cmd("SETEX", "s", "60", "v"), "+OK\r\n")
	if n := readInt(t, rw, "TTL", "s"); n != 60 {
		t.Fatalf("TTL after SETEX 60 = %d", n)
	}
	roundTrip(t, c, cmd("PSETEX", "s", "1500", "v"), "+OK\r\n")
	if n := readInt(t, rw, "PTTL", "s"); n < 1400 || n > 1500 {
		t.Fatalf("PTTL after PSETEX 1500 = %d", n)
	}

	// EXPIRE / PERSIST.
	if n := readInt(t, rw, "EXPIRE", "k", "50"); n != 1 {
		t.Fatalf("EXPIRE existing = %d", n)
	}
	if n := readInt(t, rw, "EXPIRE", "nope", "50"); n != 0 {
		t.Fatalf("EXPIRE missing = %d", n)
	}
	if n := readInt(t, rw, "PERSIST", "k"); n != 1 {
		t.Fatalf("PERSIST = %d", n)
	}
	if n := readInt(t, rw, "PERSIST", "k"); n != 0 {
		t.Fatalf("second PERSIST = %d", n)
	}

	// EXPIRE with a time in the past deletes the key.
	if n := readInt(t, rw, "EXPIRE", "k", "-1"); n != 1 {
		t.Fatalf("EXPIRE -1 = %d", n)
	}
	roundTrip(t, c, cmd("GET", "k"), "$-1\r\n")

	// A key really expires.
	roundTrip(t, c, cmd("SET", "brief", "v", "PX", "50"), "+OK\r\n")
	roundTrip(t, c, cmd("GET", "brief"), "$1\r\nv\r\n")
	time.Sleep(100 * time.Millisecond)
	roundTrip(t, c, cmd("GET", "brief"), "$-1\r\n")
	if n := readInt(t, rw, "TTL", "brief"); n != -2 {
		t.Fatalf("TTL after expiry = %d", n)
	}
}

func TestTTLErrors(t *testing.T) {
	c := dial(t, startServer(t))
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"SET", "k", "v", "EX", "0"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SET", "k", "v", "EX", "-5"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SET", "k", "v", "EX", "abc"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"SET", "k", "v", "EX"}, "-ERR syntax error\r\n"},
		{[]string{"SET", "k", "v", "EX", "10", "PX", "100"}, "-ERR syntax error\r\n"},
		{[]string{"SET", "k", "v", "EX", "10", "KEEPTTL"}, "-ERR syntax error\r\n"},
		{[]string{"SET", "k", "v", "NX"}, "-ERR syntax error\r\n"},
		{[]string{"SET", "k", "v", "EX", "9223372036854775807"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SETEX", "k", "0", "v"}, "-ERR invalid expire time in 'setex' command\r\n"},
		{[]string{"EXPIRE", "k", "x"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"EXPIRE", "k", "9223372036854775807"}, "-ERR invalid expire time in 'expire' command\r\n"},
		{[]string{"TTL"}, "-ERR wrong number of arguments for 'ttl' command\r\n"},
	} {
		roundTrip(t, c, cmd(tc.args...), tc.want)
	}
}
