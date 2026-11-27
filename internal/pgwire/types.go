package pgwire

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// ---- arguments ----------------------------------------------------------

func encodeArgCheck(v any) (driver.Value, error) {
	switch x := v.(type) {
	case nil, int64, float64, bool, string, []byte, time.Time:
		return v, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case float32:
		return float64(x), nil
	case driver.Valuer:
		return x.Value()
	}
	return nil, fmt.Errorf("pgwire: unsupported argument type %T", v)
}

func encodeArg(v driver.Value) []byte {
	switch x := v.(type) {
	case int64:
		return strconv.AppendInt(nil, x, 10)
	case float64:
		return strconv.AppendFloat(nil, x, 'g', -1, 64)
	case bool:
		if x {
			return []byte("t")
		}
		return []byte("f")
	case string:
		return []byte(x)
	case []byte:
		// bytea hex input; jsonb/json columns also accept this only as text,
		// so callers pass JSON as string.
		out := make([]byte, 2+hex.EncodedLen(len(x)))
		out[0], out[1] = '\\', 'x'
		hex.Encode(out[2:], x)
		return out
	case time.Time:
		return []byte(x.UTC().Format("2006-01-02 15:04:05.999999Z07:00"))
	}
	return []byte(fmt.Sprint(v))
}

// ---- rows ---------------------------------------------------------------

const (
	oidBool        = 16
	oidBytea       = 17
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidOID         = 26
	oidFloat4      = 700
	oidFloat8      = 701
	oidTimestamp   = 1114
	oidTimestamptz = 1184
	oidDate        = 1082
)

type rows struct {
	cols []column
	data [][][]byte
	i    int
}

func (r *rows) Columns() []string {
	out := make([]string, len(r.cols))
	for i, c := range r.cols {
		out[i] = c.name
	}
	return out
}

func (r *rows) Close() error { r.data = nil; return nil }

func (r *rows) Next(dest []driver.Value) error {
	if r.i >= len(r.data) {
		return io.EOF
	}
	row := r.data[r.i]
	r.i++
	for i, raw := range row {
		if raw == nil {
			dest[i] = nil
			continue
		}
		v, err := decode(r.cols[i].oid, raw)
		if err != nil {
			return fmt.Errorf("pgwire: column %s: %w", r.cols[i].name, err)
		}
		dest[i] = v
	}
	return nil
}

func decode(oid uint32, b []byte) (driver.Value, error) {
	s := string(b)
	switch oid {
	case oidInt2, oidInt4, oidInt8, oidOID:
		return strconv.ParseInt(s, 10, 64)
	case oidFloat4, oidFloat8:
		return strconv.ParseFloat(s, 64)
	case oidBool:
		return s == "t", nil
	case oidBytea:
		if strings.HasPrefix(s, `\x`) {
			return hex.DecodeString(s[2:])
		}
		return b, nil
	case oidTimestamptz:
		return parseTime(s, true)
	case oidTimestamp:
		return parseTime(s, false)
	case oidDate:
		return time.Parse("2006-01-02", s)
	}
	return s, nil // text, varchar, numeric, json(b), uuid ... as string
}

func parseTime(s string, tz bool) (time.Time, error) {
	if tz {
		// e.g. 2026-11-28 10:01:02.123456+09 or +05:30
		if i := strings.LastIndexAny(s, "+-"); i > 10 && len(s)-i == 3 {
			s += ":00"
		}
		return time.Parse("2006-01-02 15:04:05.999999999Z07:00", s)
	}
	return time.Parse("2006-01-02 15:04:05.999999999", s)
}

// ---- errors -------------------------------------------------------------

// Error is a PostgreSQL ErrorResponse. Code is the SQLSTATE (e.g. 23505).
type Error struct {
	Severity, Code, Message, Detail, Constraint, Table string
}

func (e *Error) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("postgres %s %s: %s (%s)", e.Severity, e.Code, e.Message, e.Detail)
	}
	return fmt.Sprintf("postgres %s %s: %s", e.Severity, e.Code, e.Message)
}

func parseError(body []byte) error {
	e := &Error{}
	r := reader{body}
	for len(r.b) > 0 && r.b[0] != 0 {
		f := r.b[0]
		r.b = r.b[1:]
		v := r.str()
		switch f {
		case 'V':
			e.Severity = v
		case 'S':
			if e.Severity == "" {
				e.Severity = v
			}
		case 'C':
			e.Code = v
		case 'M':
			e.Message = v
		case 'D':
			e.Detail = v
		case 'n':
			e.Constraint = v
		case 't':
			e.Table = v
		}
	}
	return e
}

// Code returns the SQLSTATE of err if it is (or wraps) a postgres error.
func Code(err error) string {
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

// ---- auth helpers -------------------------------------------------------

func md5Password(user, password string, salt []byte) string {
	h := md5.Sum([]byte(password + user))
	inner := hex.EncodeToString(h[:])
	h2 := md5.Sum(append([]byte(inner), salt...))
	return "md5" + hex.EncodeToString(h2[:])
}

// scramClient implements SCRAM-SHA-256 (RFC 5802 / 7677) without channel binding.
type scramClient struct {
	password, nonce, clientFirstBare, authMessage string
	saltedPassword                                []byte
}

func newScram(password string) (*scramClient, error) {
	raw := make([]byte, 18)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	return &scramClient{password: password, nonce: base64.RawStdEncoding.EncodeToString(raw)}, nil
}

func (s *scramClient) clientFirst() string {
	s.clientFirstBare = "n=,r=" + s.nonce
	return "n,," + s.clientFirstBare
}

func (s *scramClient) clientFinal(serverFirst string) (string, error) {
	attrs := scramAttrs(serverFirst)
	nonce, salt64, iterStr := attrs["r"], attrs["s"], attrs["i"]
	if !strings.HasPrefix(nonce, s.nonce) {
		return "", errors.New("pgwire: SCRAM server nonce does not extend client nonce")
	}
	salt, err := base64.StdEncoding.DecodeString(salt64)
	if err != nil {
		return "", fmt.Errorf("pgwire: SCRAM salt: %w", err)
	}
	iter, err := strconv.Atoi(iterStr)
	if err != nil || iter < 1 {
		return "", errors.New("pgwire: SCRAM bad iteration count")
	}
	s.saltedPassword, err = pbkdf2.Key(sha256.New, s.password, salt, iter, 32)
	if err != nil {
		return "", err
	}
	finalBare := "c=biws,r=" + nonce
	s.authMessage = s.clientFirstBare + "," + serverFirst + "," + finalBare
	clientKey := hmacSHA(s.saltedPassword, "Client Key")
	storedKey := sha256.Sum256(clientKey)
	sig := hmacSHA(storedKey[:], s.authMessage)
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ sig[i]
	}
	return finalBare + ",p=" + base64.StdEncoding.EncodeToString(proof), nil
}

func (s *scramClient) verifyServer(serverFinal string) error {
	attrs := scramAttrs(serverFinal)
	if e := attrs["e"]; e != "" {
		return fmt.Errorf("pgwire: SCRAM server error: %s", e)
	}
	got, err := base64.StdEncoding.DecodeString(attrs["v"])
	if err != nil {
		return errors.New("pgwire: SCRAM bad server signature")
	}
	serverKey := hmacSHA(s.saltedPassword, "Server Key")
	want := hmacSHA(serverKey, s.authMessage)
	if !hmac.Equal(got, want) {
		return errors.New("pgwire: SCRAM server signature mismatch")
	}
	return nil
}

func scramAttrs(s string) map[string]string {
	m := map[string]string{}
	for _, part := range strings.Split(strings.TrimRight(s, "\x00"), ",") {
		if len(part) > 2 && part[1] == '=' {
			m[part[:1]] = part[2:]
		}
	}
	return m
}

func hmacSHA(key []byte, msg string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(msg))
	return h.Sum(nil)
}
