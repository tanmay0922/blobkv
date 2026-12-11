package cluster

import (
	"strings"
	"testing"
)

// Reference values from a real Redis 8 server: CLUSTER KEYSLOT <key>.
func TestSlotMatchesRedis(t *testing.T) {
	for _, tc := range []struct {
		key  string
		slot int
	}{
		{"", 0},
		{"a", 15495},
		{"foo", 12182},
		{"bar", 5061},
		{"hello", 866},
		{"somekey", 11058},
		{"user:1", 10778},
		{"{user1000}.following", 3443}, // hash tag: only "user1000" is hashed
		{"{user1000}.followers", 3443},
		{"foo{}{bar}", 8363},    // empty tag: the whole key is hashed
		{"foo{{bar}}zap", 4015}, // tag is "{bar"
		{"foo{bar}{zap}", 5061}, // only the first tag counts: same as "bar"
		{"{}", 15257},
		{"tanmay", 1447},
		{"layout:user:000042", 9816},
	} {
		if got := Slot(tc.key); got != tc.slot {
			t.Errorf("Slot(%q) = %d, want %d", tc.key, got, tc.slot)
		}
	}
}

func TestCRC16CheckValue(t *testing.T) {
	// The standard check value for CRC-16/XMODEM.
	if got := crc16("123456789"); got != 0x31C3 {
		t.Fatalf("crc16 = %#x, want 0x31c3", got)
	}
}

const threeNodes = "127.0.0.1:7001=0-5460,127.0.0.1:7002=5461-10922,127.0.0.1:7003=10923-16383"

func TestParse(t *testing.T) {
	c, err := Parse(threeNodes, "127.0.0.1:7002")
	if err != nil {
		t.Fatal(err)
	}
	if c.Me().Addr != "127.0.0.1:7002" || !c.Owns(5461) || !c.Owns(10922) || c.Owns(5460) || c.Owns(10923) {
		t.Fatalf("wrong ownership: %+v", c.Me())
	}
	if got := c.Owner(12182).Addr; got != "127.0.0.1:7003" {
		t.Fatalf("owner of 12182 = %s", got)
	}
	if len(c.Me().ID) != 40 || c.Nodes[0].ID == c.Nodes[1].ID {
		t.Fatalf("bad node IDs: %q %q", c.Nodes[0].ID, c.Nodes[1].ID)
	}

	// Order in the spec doesn't matter.
	c2, err := Parse("127.0.0.1:7003=10923-16383, 127.0.0.1:7001=0-5460,127.0.0.1:7002=5461-10922", "127.0.0.1:7001")
	if err != nil || c2.Nodes[0].Addr != "127.0.0.1:7001" {
		t.Fatalf("unsorted spec: %v %+v", err, c2)
	}
}

func TestParseRejectsBadMaps(t *testing.T) {
	for _, tc := range []struct{ spec, self, want string }{
		{"127.0.0.1:7001=0-5000,127.0.0.1:7002=5461-16383", "127.0.0.1:7001", "not owned"},
		{"127.0.0.1:7001=0-6000,127.0.0.1:7002=5461-16383", "127.0.0.1:7001", "more than one node"},
		{"127.0.0.1:7001=0-16000", "127.0.0.1:7001", "not owned"},
		{"127.0.0.1:7001=0-16384", "127.0.0.1:7001", "bad slot range"},
		{"127.0.0.1:7001=100-50", "127.0.0.1:7001", "bad slot range"},
		{"127.0.0.1:7001", "127.0.0.1:7001", "want host:port"},
		{"nohostport=0-16383", "nohostport", "missing port"},
		{threeNodes, "127.0.0.1:9999", "not in the slot map"},
		{"127.0.0.1:7001=0-8191,127.0.0.1:7001=8192-16383", "127.0.0.1:7001", "listed twice"},
	} {
		_, err := Parse(tc.spec, tc.self)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Parse(%q): got %v, want error containing %q", tc.spec, err, tc.want)
		}
	}
}
