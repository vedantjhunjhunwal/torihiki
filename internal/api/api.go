// Package api is Torihiki's HTTP layer: routing, auth stand-in, idempotency
// headers, error mapping, request logging and metrics.
package api

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/market"
	"github.com/vedantjhunjhunwal/torihiki/internal/obs"
	"github.com/vedantjhunjhunwal/torihiki/internal/search"
)

// Server wires handlers to the service.
type Server struct {
	Market  *market.Service
	Index   *search.Index
	DB      *sql.DB
	Log     *slog.Logger
	Metrics *obs.Registry
	Ready   *atomic.Bool

	reqs     *obs.CounterVec
	latency  *obs.HistogramVec
	outcomes *obs.CounterVec
}

// Handler returns the root handler with middleware applied.
func (s *Server) Handler() http.Handler {
	if s.Metrics == nil {
		s.Metrics = &obs.Registry{}
	}
	if s.Ready == nil {
		s.Ready = &atomic.Bool{}
		s.Ready.Store(true)
	}
	s.reqs = s.Metrics.Counter("torihiki_http_requests_total", "HTTP requests by route and status code.", "route", "code")
	s.latency = s.Metrics.Histogram("torihiki_http_request_duration_seconds", "HTTP request latency by route.", obs.DefaultBuckets, "route")
	s.outcomes = s.Metrics.Counter("torihiki_purchase_outcomes_total", "Purchase attempts by outcome.", "outcome")

	mux := http.NewServeMux()
	route := func(pattern string, h func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, s.wrap(pattern, h))
	}
	route("GET /healthz", func(w http.ResponseWriter, r *http.Request) error {
		return writeJSON(w, 200, map[string]string{"status": "ok"})
	})
	route("GET /readyz", s.readyz)
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		s.Metrics.Write(w)
	})
	route("POST /v1/items", s.listItem)
	route("GET /v1/items/{id}", s.getItem)
	route("POST /v1/items/{id}/purchase", s.purchase)
	route("GET /v1/orders/{id}", s.getOrder)
	route("POST /v1/orders/{id}/ship", s.orderAction("ship"))
	route("POST /v1/orders/{id}/receive", s.orderAction("receive"))
	route("POST /v1/orders/{id}/cancel", s.orderAction("cancel"))
	route("GET /v1/search", s.search)
	route("GET /v1/admin/audit", s.audit)
	return mux
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(c int) { w.code = c; w.ResponseWriter.WriteHeader(c) }

// wrap adds request id, panic recovery, body limit, error mapping, access
// log and metrics around one route.
func (s *Server) wrap(route string, h func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rid := r.Header.Get("X-Request-ID")
		if rid == "" || len(rid) > 64 {
			b := make([]byte, 8)
			rand.Read(b)
			rid = hex.EncodeToString(b)
		}
		w.Header().Set("X-Request-ID", rid)
		sw := &statusWriter{ResponseWriter: w, code: 200}
		r.Body = http.MaxBytesReader(sw, r.Body, 64<<10)
		defer func() {
			if p := recover(); p != nil {
				s.Log.Error("panic", "request_id", rid, "route", route, "panic", fmt.Sprint(p))
				writeJSON(sw, 500, apiError{"internal", "internal error"})
			}
			d := time.Since(start)
			s.reqs.Inc(route, strconv.Itoa(sw.code))
			s.latency.Observe(d.Seconds(), route)
			lvl := slog.LevelInfo
			if sw.code >= 500 {
				lvl = slog.LevelError
			}
			s.Log.Log(r.Context(), lvl, "request", "request_id", rid, "route", route, "path", r.URL.Path,
				"status", sw.code, "duration_ms", float64(d.Microseconds())/1000, "user_id", r.Header.Get("X-User-ID"))
		}()
		if err := h(sw, r); err != nil {
			s.writeError(sw, rid, err)
		}
	})
}

type apiError struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

func (s *Server) writeError(w http.ResponseWriter, rid string, err error) {
	code, kind := http.StatusInternalServerError, "internal"
	switch {
	case errors.Is(err, errUnauthenticated):
		code, kind = 401, "unauthenticated"
	case errors.Is(err, market.ErrNotFound):
		code, kind = 404, "not_found"
	case errors.Is(err, market.ErrForbidden):
		code, kind = 403, "forbidden"
	case errors.Is(err, market.ErrKeyReuse):
		code, kind = 422, "idempotency_key_reused"
	case errors.Is(err, market.ErrInProgress):
		code, kind = 409, "request_in_progress"
	case errors.Is(err, market.ErrConflict):
		code, kind = 409, "conflict"
	case errors.Is(err, market.ErrInvalid), errors.Is(err, errBadRequest):
		code, kind = 400, "invalid_request"
	case errors.Is(err, market.ErrPayPending):
		code, kind = 503, "payment_pending"
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		code, kind = 503, "timeout"
	}
	msg := err.Error()
	if code == 500 {
		s.Log.Error("internal error", "request_id", rid, "err", err)
		msg = "internal error (request id " + rid + ")"
	}
	writeJSON(w, code, apiError{kind, msg})
}

var (
	errUnauthenticated = errors.New("X-User-ID header required")
	errBadRequest      = errors.New("bad request")
)

// userID reads the caller. In production an auth gateway verifies the token
// and injects this header; the service never trusts it from the internet.
func userID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.Header.Get("X-User-ID"), 10, 64)
	if err != nil || id <= 0 {
		return 0, errUnauthenticated
	}
	return id, nil
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("%w: id must be a positive integer", errBadRequest)
	}
	return id, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) error {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	return json.NewEncoder(w).Encode(v)
}

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%w: %v", errBadRequest, err)
	}
	return nil
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if !s.Ready.Load() {
		return writeJSON(w, 503, map[string]string{"status": "loading search index"})
	}
	if err := s.DB.PingContext(ctx); err != nil {
		return writeJSON(w, 503, map[string]string{"status": "database unreachable"})
	}
	return writeJSON(w, 200, map[string]string{"status": "ready"})
}

func (s *Server) listItem(w http.ResponseWriter, r *http.Request) error {
	uid, err := userID(r)
	if err != nil {
		return err
	}
	var in market.NewItem
	if err := decode(r, &in); err != nil {
		return err
	}
	it, err := s.Market.ListItem(r.Context(), uid, in)
	if err != nil {
		return err
	}
	return writeJSON(w, 201, it)
}

func (s *Server) getItem(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	it, err := s.Market.GetItem(r.Context(), id)
	if err != nil {
		return err
	}
	return writeJSON(w, 200, it)
}

func (s *Server) purchase(w http.ResponseWriter, r *http.Request) error {
	uid, err := userID(r)
	if err != nil {
		return err
	}
	id, err := pathID(r)
	if err != nil {
		return err
	}
	resp, replayed, err := s.Market.Purchase(r.Context(), uid, id, r.Header.Get("Idempotency-Key"))
	if err != nil {
		if errors.Is(err, market.ErrPayPending) {
			s.outcomes.Inc("payment_pending")
		}
		return err
	}
	outcome := map[int]string{201: "purchased", 402: "payment_failed", 409: "sold_out", 403: "own_item", 404: "not_found"}[resp.Status]
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		outcome = "replayed"
	}
	s.outcomes.Inc(outcome)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.Status)
	_, err = w.Write(append(resp.Body, '\n'))
	return err
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) error {
	uid, err := userID(r)
	if err != nil {
		return err
	}
	id, err := pathID(r)
	if err != nil {
		return err
	}
	o, err := s.Market.GetOrder(r.Context(), uid, id)
	if err != nil {
		return err
	}
	return writeJSON(w, 200, o)
}

func (s *Server) orderAction(action string) func(http.ResponseWriter, *http.Request) error {
	return func(w http.ResponseWriter, r *http.Request) error {
		uid, err := userID(r)
		if err != nil {
			return err
		}
		id, err := pathID(r)
		if err != nil {
			return err
		}
		var o market.Order
		switch action {
		case "ship":
			o, err = s.Market.Ship(r.Context(), uid, id)
		case "cancel":
			o, err = s.Market.Cancel(r.Context(), uid, id)
		case "receive":
			var in struct {
				Rating string `json:"rating"`
			}
			if err := decode(r, &in); err != nil {
				return err
			}
			o, err = s.Market.Receive(r.Context(), uid, id, in.Rating)
		}
		if err != nil {
			return err
		}
		return writeJSON(w, 200, o)
	}
}

type searchResponse struct {
	Items   []market.Item `json:"items"`
	Total   int           `json:"total"`
	Relaxed bool          `json:"relaxed"`
}

func (s *Server) search(w http.ResponseWriter, r *http.Request) error {
	v := r.URL.Query()
	num := func(k string) (int, error) {
		if v.Get(k) == "" {
			return 0, nil
		}
		n, err := strconv.Atoi(v.Get(k))
		if err != nil || n < 0 {
			return 0, fmt.Errorf("%w: %s must be a non-negative integer", errBadRequest, k)
		}
		return n, nil
	}
	q := search.Query{Text: v.Get("q"), Category: v.Get("category"), Sort: v.Get("sort")}
	var err error
	if q.MinPrice, err = num("min_price"); err != nil {
		return err
	}
	if q.MaxPrice, err = num("max_price"); err != nil {
		return err
	}
	if q.Limit, err = num("limit"); err != nil {
		return err
	}
	if q.Offset, err = num("offset"); err != nil {
		return err
	}
	if q.Limit == 0 || q.Limit > 100 {
		q.Limit = 30
	}
	switch q.Sort {
	case "", "relevance", "newest", "price_asc", "price_desc":
	default:
		return fmt.Errorf("%w: sort must be relevance, newest, price_asc or price_desc", errBadRequest)
	}
	if len([]rune(q.Text)) > 200 {
		return fmt.Errorf("%w: q is too long", errBadRequest)
	}
	res := s.Index.Search(q)
	items, err := s.hydrate(r.Context(), res.Hits)
	if err != nil {
		return err
	}
	return writeJSON(w, 200, searchResponse{Items: items, Total: res.Total, Relaxed: res.Relaxed})
}

// hydrate loads the current rows for hits in rank order, dropping items that
// are no longer on sale (the index can lag the database by a moment).
func (s *Server) hydrate(ctx context.Context, hits []search.Hit) ([]market.Item, error) {
	out := []market.Item{}
	if len(hits) == 0 {
		return out, nil
	}
	ids := make([]string, len(hits))
	for i, h := range hits {
		ids[i] = strconv.FormatInt(h.ID, 10)
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT id, seller_id, title, description, category, brand, condition, price, status, version, created_at
		FROM items WHERE id = ANY (string_to_array($1, ',')::bigint[])`, strings.Join(ids, ","))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byID := map[int64]market.Item{}
	for rows.Next() {
		var it market.Item
		if err := rows.Scan(&it.ID, &it.SellerID, &it.Title, &it.Description, &it.Category, &it.Brand, &it.Condition, &it.Price, &it.Status, &it.Version, &it.CreatedAt); err != nil {
			return nil, err
		}
		byID[it.ID] = it
	}
	for _, h := range hits {
		if it, ok := byID[h.ID]; ok && it.Status == "on_sale" {
			out = append(out, it)
		}
	}
	return out, rows.Err()
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) error {
	rep, err := s.Market.Audit(r.Context())
	if err != nil {
		return err
	}
	code := 200
	if !rep.OK {
		code = 500
	}
	return writeJSON(w, code, rep)
}
