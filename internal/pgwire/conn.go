// Package pgwire is a small database/sql driver for PostgreSQL that speaks the
// frontend/backend protocol v3 directly over TCP.
//
// It exists so that Torihiki builds with the Go standard library alone. It
// supports what the service needs and nothing more: SCRAM-SHA-256, MD5 and
// cleartext auth, the extended query protocol with text-format parameters and
// results, the simple query protocol for migrations, transactions with an
// isolation level, context cancellation and SQLSTATE-carrying errors.
// Swapping it for pgx's stdlib driver is a one-line import change.
package pgwire

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

func init() { sql.Register("pgwire", &Driver{}) }

// Driver implements driver.Driver and driver.DriverContext.
type Driver struct{}

func (d *Driver) Open(dsn string) (driver.Conn, error) {
	c, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return c.Connect(context.Background())
}

func (d *Driver) OpenConnector(dsn string) (driver.Connector, error) {
	cfg, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return &connector{cfg: cfg, drv: d}, nil
}

type config struct {
	host, port, user, password, database, appName string
	connectTimeout                                time.Duration
}

// parseDSN accepts postgres://user:pass@host:port/db?application_name=x&connect_timeout=5
func parseDSN(dsn string) (config, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return config{}, fmt.Errorf("pgwire: bad dsn: %w", err)
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return config{}, errors.New("pgwire: dsn must start with postgres://")
	}
	c := config{host: u.Hostname(), port: u.Port(), database: strings.TrimPrefix(u.Path, "/"), connectTimeout: 5 * time.Second}
	if c.host == "" {
		c.host = "127.0.0.1"
	}
	if c.port == "" {
		c.port = "5432"
	}
	if u.User != nil {
		c.user = u.User.Username()
		c.password, _ = u.User.Password()
	}
	q := u.Query()
	c.appName = q.Get("application_name")
	if s := q.Get("connect_timeout"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			return config{}, fmt.Errorf("pgwire: bad connect_timeout: %w", err)
		}
		c.connectTimeout = time.Duration(n) * time.Second
	}
	if m := q.Get("sslmode"); m != "" && m != "disable" {
		return config{}, errors.New("pgwire: only sslmode=disable is supported; terminate TLS in a sidecar (e.g. Cloud SQL Auth Proxy)")
	}
	return c, nil
}

type connector struct {
	cfg config
	drv *Driver
}

func (c *connector) Driver() driver.Driver { return c.drv }

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	d := net.Dialer{Timeout: c.cfg.connectTimeout}
	nc, err := d.DialContext(ctx, "tcp", net.JoinHostPort(c.cfg.host, c.cfg.port))
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetKeepAlive(true)
	}
	cn := &conn{nc: nc, r: bufio.NewReaderSize(nc, 32<<10), w: bufio.NewWriterSize(nc, 16<<10), cfg: c.cfg}
	if dl, ok := ctx.Deadline(); ok {
		_ = nc.SetDeadline(dl)
	}
	if err := cn.startup(); err != nil {
		nc.Close()
		return nil, err
	}
	_ = nc.SetDeadline(time.Time{})
	return cn, nil
}

// conn is one PostgreSQL session. database/sql never uses a conn from two
// goroutines at once, so it needs no lock.
type conn struct {
	nc       net.Conn
	r        *bufio.Reader
	w        *bufio.Writer
	cfg      config
	txStatus byte // from ReadyForQuery: 'I' idle, 'T' in tx, 'E' failed tx
	bad      atomic.Bool
	params   map[string]string
}

// ---- framing ------------------------------------------------------------

type msgBuf []byte

func (b *msgBuf) byte1(c byte)   { *b = append(*b, c) }
func (b *msgBuf) int16(n int)    { *b = binary.BigEndian.AppendUint16(*b, uint16(n)) }
func (b *msgBuf) int32(n int)    { *b = binary.BigEndian.AppendUint32(*b, uint32(n)) }
func (b *msgBuf) str(s string)   { *b = append(append(*b, s...), 0) }
func (b *msgBuf) bytes(p []byte) { *b = append(*b, p...) }

// begin starts a typed message and returns the offset of its length field.
func (b *msgBuf) begin(typ byte) int {
	if typ != 0 {
		*b = append(*b, typ)
	}
	off := len(*b)
	*b = append(*b, 0, 0, 0, 0)
	return off
}
func (b *msgBuf) end(off int) { binary.BigEndian.PutUint32((*b)[off:], uint32(len(*b)-off)) }

func (c *conn) send(b msgBuf) error {
	if _, err := c.w.Write(b); err != nil {
		return c.fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		return c.fatal(err)
	}
	return nil
}

// recv reads one backend message. The returned slice is only valid until the
// next call.
func (c *conn) recv() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, c.fatal(err)
	}
	n := int(binary.BigEndian.Uint32(hdr[1:])) - 4
	if n < 0 || n > 1<<30 {
		return 0, nil, c.fatal(fmt.Errorf("pgwire: bad message length %d", n))
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(c.r, body); err != nil {
		return 0, nil, c.fatal(err)
	}
	return hdr[0], body, nil
}

func (c *conn) fatal(err error) error {
	c.bad.Store(true)
	return err
}

type reader struct{ b []byte }

func (r *reader) int16() int { v := int(int16(binary.BigEndian.Uint16(r.b))); r.b = r.b[2:]; return v }
func (r *reader) int32() int { v := int(int32(binary.BigEndian.Uint32(r.b))); r.b = r.b[4:]; return v }
func (r *reader) str() string {
	i := 0
	for i < len(r.b) && r.b[i] != 0 {
		i++
	}
	s := string(r.b[:i])
	if i < len(r.b) {
		i++
	}
	r.b = r.b[i:]
	return s
}
func (r *reader) next(n int) []byte { v := r.b[:n]; r.b = r.b[n:]; return v }

// ---- startup and auth ---------------------------------------------------

func (c *conn) startup() error {
	var b msgBuf
	off := b.begin(0)
	b.int32(196608) // protocol 3.0
	b.str("user")
	b.str(c.cfg.user)
	if c.cfg.database != "" {
		b.str("database")
		b.str(c.cfg.database)
	}
	if c.cfg.appName != "" {
		b.str("application_name")
		b.str(c.cfg.appName)
	}
	b.str("client_encoding")
	b.str("UTF8")
	b.str("DateStyle")
	b.str("ISO")
	b.byte1(0)
	b.end(off)
	if err := c.send(b); err != nil {
		return err
	}
	c.params = map[string]string{}
	var scram *scramClient
	for {
		t, body, err := c.recv()
		if err != nil {
			return err
		}
		switch t {
		case 'R':
			if err := c.auth(body, &scram); err != nil {
				return err
			}
		case 'S':
			r := reader{body}
			k := r.str()
			c.params[k] = r.str()
		case 'K': // BackendKeyData: not needed, cancellation closes the socket
		case 'N':
		case 'E':
			return parseError(body)
		case 'Z':
			c.txStatus = body[0]
			return nil
		default:
			return c.fatal(fmt.Errorf("pgwire: unexpected message %q during startup", t))
		}
	}
}

func (c *conn) auth(body []byte, scram **scramClient) error {
	r := reader{body}
	switch code := r.int32(); code {
	case 0: // AuthenticationOk
		return nil
	case 3: // cleartext
		return c.sendPassword(c.cfg.password)
	case 5: // MD5
		salt := r.next(4)
		return c.sendPassword(md5Password(c.cfg.user, c.cfg.password, salt))
	case 10: // SASL: list of mechanisms
		var mechs []string
		for len(r.b) > 1 {
			mechs = append(mechs, r.str())
		}
		ok := false
		for _, m := range mechs {
			ok = ok || m == "SCRAM-SHA-256"
		}
		if !ok {
			return fmt.Errorf("pgwire: server offers %v, need SCRAM-SHA-256", mechs)
		}
		s, err := newScram(c.cfg.password)
		if err != nil {
			return err
		}
		*scram = s
		first := s.clientFirst()
		var b msgBuf
		off := b.begin('p')
		b.str("SCRAM-SHA-256")
		b.int32(len(first))
		b.bytes([]byte(first))
		b.end(off)
		return c.send(b)
	case 11: // SASLContinue
		if *scram == nil {
			return errors.New("pgwire: SASLContinue without SASL")
		}
		final, err := (*scram).clientFinal(string(r.b))
		if err != nil {
			return err
		}
		var b msgBuf
		off := b.begin('p')
		b.bytes([]byte(final))
		b.end(off)
		return c.send(b)
	case 12: // SASLFinal
		if *scram == nil {
			return errors.New("pgwire: SASLFinal without SASL")
		}
		return (*scram).verifyServer(string(r.b))
	default:
		return fmt.Errorf("pgwire: unsupported auth method %d", code)
	}
}

func (c *conn) sendPassword(p string) error {
	var b msgBuf
	off := b.begin('p')
	b.str(p)
	b.end(off)
	return c.send(b)
}

// ---- driver.Conn --------------------------------------------------------

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return &stmt{c: c, q: query}, nil
}

func (c *conn) Close() error {
	var b msgBuf
	off := b.begin('X')
	b.end(off)
	_ = c.send(b)
	return c.nc.Close()
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	q := "BEGIN"
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault:
	case sql.LevelReadCommitted:
		q += " ISOLATION LEVEL READ COMMITTED"
	case sql.LevelRepeatableRead, sql.LevelSnapshot:
		q += " ISOLATION LEVEL REPEATABLE READ"
	case sql.LevelSerializable:
		q += " ISOLATION LEVEL SERIALIZABLE"
	default:
		return nil, fmt.Errorf("pgwire: isolation level %v not supported", opts.Isolation)
	}
	if opts.ReadOnly {
		q += " READ ONLY"
	}
	if _, err := c.ExecContext(ctx, q, nil); err != nil {
		return nil, err
	}
	return &tx{c: c}, nil
}

func (c *conn) Ping(ctx context.Context) error {
	_, err := c.ExecContext(ctx, "SELECT 1", nil)
	return err
}

// ResetSession is called before a pooled connection is reused.
func (c *conn) ResetSession(ctx context.Context) error {
	if c.bad.Load() || c.txStatus != 'I' {
		return driver.ErrBadConn
	}
	return nil
}

func (c *conn) IsValid() bool { return !c.bad.Load() && c.txStatus == 'I' }

func (c *conn) CheckNamedValue(nv *driver.NamedValue) error {
	v, err := encodeArgCheck(nv.Value)
	if err != nil {
		return err
	}
	nv.Value = v
	return nil
}

type tx struct{ c *conn }

func (t *tx) Commit() error {
	if t.c.txStatus == 'E' {
		_, _ = t.c.ExecContext(context.Background(), "ROLLBACK", nil)
		return errors.New("pgwire: transaction failed earlier and was rolled back")
	}
	_, err := t.c.ExecContext(context.Background(), "COMMIT", nil)
	return err
}

func (t *tx) Rollback() error {
	_, err := t.c.ExecContext(context.Background(), "ROLLBACK", nil)
	return err
}

// ---- queries ------------------------------------------------------------

// watch makes a blocked socket read return when ctx is cancelled. Postgres
// state is unknown after that, so the connection is marked bad and discarded.
//
// The socket deadline is set only after ctx is done, never to ctx's own
// deadline: otherwise the socket can time out a moment before the context
// reports DeadlineExceeded, and callers would see a raw i/o timeout.
func (c *conn) watch(ctx context.Context) func() {
	if ctx.Done() == nil {
		return func() {}
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
			c.bad.Store(true)
			_ = c.nc.SetDeadline(time.Unix(1, 0))
		case <-stop:
		}
	}()
	return func() {
		close(stop)
		<-done
		if !c.bad.Load() {
			_ = c.nc.SetDeadline(time.Time{})
		}
	}
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.bad.Load() {
		return nil, driver.ErrBadConn
	}
	defer c.watch(ctx)()
	res, err := c.run(query, args)
	if err != nil {
		return nil, ctxErr(ctx, err)
	}
	return result(res.affected), nil
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.bad.Load() {
		return nil, driver.ErrBadConn
	}
	defer c.watch(ctx)()
	res, err := c.run(query, args)
	if err != nil {
		return nil, ctxErr(ctx, err)
	}
	return &rows{cols: res.cols, data: res.rows}, nil
}

func ctxErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var ne net.Error
	if dl, ok := ctx.Deadline(); ok && errors.As(err, &ne) && ne.Timeout() && !time.Now().Before(dl) {
		return context.DeadlineExceeded
	}
	return err
}

type queryResult struct {
	cols     []column
	rows     [][][]byte
	affected int64
}

type column struct {
	name string
	oid  uint32
}

// run executes one query. With no arguments it uses the simple protocol (which
// also allows several statements, used for migrations); otherwise the unnamed
// extended-protocol statement with text-format parameters. Results are read
// fully before returning, which keeps the connection state machine simple.
func (c *conn) run(query string, args []driver.NamedValue) (*queryResult, error) {
	var b msgBuf
	if len(args) == 0 {
		off := b.begin('Q')
		b.str(query)
		b.end(off)
	} else {
		off := b.begin('P') // Parse
		b.str("")
		b.str(query)
		b.int16(0)
		b.end(off)
		off = b.begin('B') // Bind
		b.str("")
		b.str("")
		b.int16(0) // all params text
		b.int16(len(args))
		for _, a := range args {
			if a.Value == nil {
				b.int32(-1)
				continue
			}
			v := encodeArg(a.Value)
			b.int32(len(v))
			b.bytes(v)
		}
		b.int16(0) // all results text
		b.end(off)
		off = b.begin('D') // Describe portal
		b.byte1('P')
		b.str("")
		b.end(off)
		off = b.begin('E') // Execute
		b.str("")
		b.int32(0)
		b.end(off)
		off = b.begin('S') // Sync
		b.end(off)
	}
	if err := c.send(b); err != nil {
		return nil, err
	}
	res := &queryResult{}
	var firstErr error
	for {
		t, body, err := c.recv()
		if err != nil {
			return nil, err
		}
		switch t {
		case '1', '2', 'n', 'I', 'N', 'S': // ParseComplete, BindComplete, NoData, EmptyQuery, Notice, ParameterStatus
		case 'T':
			r := reader{body}
			n := r.int16()
			res.cols = make([]column, n)
			for i := range res.cols {
				res.cols[i].name = r.str()
				r.next(6)
				res.cols[i].oid = uint32(r.int32())
				r.next(8)
			}
			res.rows = res.rows[:0]
		case 'D':
			r := reader{body}
			n := r.int16()
			row := make([][]byte, n)
			for i := range row {
				l := r.int32()
				if l >= 0 {
					row[i] = r.next(l) // body is freshly allocated per message
				}
			}
			res.rows = append(res.rows, row)
		case 'C':
			res.affected = parseTag(string(body[:len(body)-1]))
		case 'E':
			if firstErr == nil {
				firstErr = parseError(body)
			}
		case 'Z':
			c.txStatus = body[0]
			if firstErr != nil {
				return nil, firstErr
			}
			return res, nil
		default:
			return nil, c.fatal(fmt.Errorf("pgwire: unexpected message %q", t))
		}
	}
}

func parseTag(tag string) int64 {
	f := strings.Fields(tag)
	if len(f) < 2 {
		return 0
	}
	n, _ := strconv.ParseInt(f[len(f)-1], 10, 64)
	return n
}

type result int64

func (r result) LastInsertId() (int64, error) {
	return 0, errors.New("pgwire: use RETURNING")
}
func (r result) RowsAffected() (int64, error) { return int64(r), nil }

type stmt struct {
	c *conn
	q string
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return -1 }
func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.c.ExecContext(context.Background(), s.q, named(args))
}
func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.c.QueryContext(context.Background(), s.q, named(args))
}
func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.c.ExecContext(ctx, s.q, args)
}
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.c.QueryContext(ctx, s.q, args)
}

func named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}
