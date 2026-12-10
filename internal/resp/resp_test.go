package resp

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func readAll(t *testing.T, input string) ([][]string, error) {
	t.Helper()
	r := NewReader(strings.NewReader(input))
	var cmds [][]string
	for {
		args, err := r.ReadCommand()
		if err != nil {
			if err == io.EOF {
				return cmds, nil
			}
			return cmds, err
		}
		var s []string
		for _, a := range args {
			s = append(s, string(a))
		}
		cmds = append(cmds, s)
	}
}

func TestReadCommand(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  [][]string
	}{
		{"array", "*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$6\r\ntanmay\r\n", [][]string{{"SET", "name", "tanmay"}}},
		{"value with CRLF inside", "*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n", [][]string{{"ECHO", "a\r\nb"}}},
		{"empty value", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n", [][]string{{"SET", "k", ""}}},
		{"pipelined", "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}, {"PING"}}},
		{"inline", "SET  a   b\r\n", [][]string{{"SET", "a", "b"}}},
		{"inline LF only", "PING\n", [][]string{{"PING"}}},
		{"blank lines and empty arrays skipped", "\r\n*0\r\nPING\r\n", [][]string{{"PING"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := readAll(t, tt.input)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
			for i := range got {
				if strings.Join(got[i], "|") != strings.Join(tt.want[i], "|") {
					t.Fatalf("command %d: got %q, want %q", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestReadCommandErrors(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  error
	}{
		{"not a bulk string", "*1\r\n:5\r\n", ErrProtocol},
		{"bad length", "*x\r\n", ErrProtocol},
		{"negative bulk length", "*1\r\n$-5\r\n", ErrProtocol},
		{"bulk too large", "*1\r\n$999999999999\r\n", ErrProtocol},
		{"missing CRLF after bulk", "*1\r\n$4\r\nPINGxx", ErrProtocol},
		{"line too long", strings.Repeat("A", maxLineLen+10) + "\r\n", ErrProtocol},
		{"hang up mid-command", "*2\r\n$3\r\nGET\r\n", io.ErrUnexpectedEOF},
		{"hang up mid-value", "*1\r\n$10\r\nabc", io.ErrUnexpectedEOF},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := readAll(t, tt.input)
			if !errors.Is(err, tt.want) {
				t.Fatalf("got error %v, want %v", err, tt.want)
			}
		})
	}
}

func TestWriter(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.SimpleString("OK")
	w.Error("ERR bad\r\nthing")
	w.Integer(-3)
	w.Bulk([]byte("hi"))
	w.Bulk(nil)
	w.Null()
	w.ArrayHeader(0)
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	want := "+OK\r\n-ERR bad  thing\r\n:-3\r\n$2\r\nhi\r\n$0\r\n\r\n$-1\r\n*0\r\n"
	if got := buf.String(); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
