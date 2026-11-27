package pgwire

import "testing"

// Backend messages come from the network: parsing must never panic,
// whatever bytes arrive.
func FuzzParseError(f *testing.F) {
	f.Add([]byte("SERROR\x00C23505\x00Mduplicate key\x00\x00"))
	f.Add([]byte{})
	f.Add([]byte("C"))
	f.Fuzz(func(t *testing.T, b []byte) {
		_ = parseError(b).Error()
	})
}

func FuzzParseDSN(f *testing.F) {
	f.Add("postgres://u:p@localhost:5432/db?connect_timeout=3")
	f.Add("postgresql://h/db?sslmode=require")
	f.Add("::")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := parseDSN(s)
		if err == nil && (c.host == "" || c.port == "") {
			t.Fatalf("accepted %q without host/port: %+v", s, c)
		}
	})
}

func FuzzDecode(f *testing.F) {
	f.Add(uint32(oidTimestamptz), []byte("2026-11-28 09:30:15.123456+09"))
	f.Add(uint32(oidBytea), []byte(`\x00ff`))
	f.Add(uint32(oidInt8), []byte("-9223372036854775808"))
	f.Fuzz(func(t *testing.T, oid uint32, b []byte) {
		_, _ = decode(oid, b) // errors are fine; panics are not
	})
}

func FuzzSCRAMServerFirst(f *testing.F) {
	f.Add("r=abc,s=c2FsdA==,i=4096")
	f.Add("r=,s=,i=0")
	f.Fuzz(func(t *testing.T, serverFirst string) {
		s, _ := newScram("pw")
		s.clientFirst()
		_, _ = s.clientFinal(serverFirst)
	})
}
