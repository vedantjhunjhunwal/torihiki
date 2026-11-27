// Command torihiki runs the marketplace transaction and search service.
//
// Configuration is by environment variable:
//
//	TORIHIKI_DSN       postgres://user:pass@host:5432/db (required)
//	PORT               HTTP port (default 8080)
//	RECONCILE_AFTER    settle purchases with unknown payment after this long (default 2m)
//	DB_MAX_CONNS       connection pool size (default 32)
//	SEED_USERS         create demo users 1..N at startup (default 0)
//	PSP_LOSE_EVERY     fault injection: lose every n-th PSP response (default 0, off)
//	PSP_LATENCY_MS     fault injection: add latency to every PSP call (default 0)
//	DEBUG_ADDR         serve net/http/pprof here, e.g. 127.0.0.1:6060 (default off;
//	                   keep it off the public interface)
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on http.DefaultServeMux
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/api"
	"github.com/vedantjhunjhunwal/torihiki/internal/db"
	"github.com/vedantjhunjhunwal/torihiki/internal/market"
	"github.com/vedantjhunjhunwal/torihiki/internal/obs"
	"github.com/vedantjhunjhunwal/torihiki/internal/outbox"
	"github.com/vedantjhunjhunwal/torihiki/internal/psp"
	"github.com/vedantjhunjhunwal/torihiki/internal/search"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	n, err := strconv.Atoi(env(k, strconv.Itoa(def)))
	if err != nil {
		return def
	}
	return n
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(log); err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	dsn := os.Getenv("TORIHIKI_DSN")
	if dsn == "" {
		return errors.New("TORIHIKI_DSN is required")
	}
	reconcileAfter, err := time.ParseDuration(env("RECONCILE_AFTER", "2m"))
	if err != nil {
		return fmt.Errorf("RECONCILE_AFTER: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	d, err := db.Open(ctx, dsn, envInt("DB_MAX_CONNS", 32))
	if err != nil {
		return err
	}
	defer d.Close()
	if err := db.Migrate(ctx, d); err != nil {
		return err
	}
	pay := psp.New(d)
	pay.Faults.LoseResponseEvery.Store(int64(envInt("PSP_LOSE_EVERY", 0)))
	pay.Faults.Latency.Store(int64(time.Duration(envInt("PSP_LATENCY_MS", 0)) * time.Millisecond))
	svc := market.New(d, pay)
	for i := 1; i <= envInt("SEED_USERS", 0); i++ {
		if err := svc.EnsureUser(ctx, int64(i), fmt.Sprintf("user%d", i)); err != nil {
			return err
		}
	}

	reg := &obs.Registry{}
	ix := search.NewIndex()
	ready := &atomic.Bool{}
	srv := &api.Server{Market: svc, Index: ix, DB: d, Log: log, Metrics: reg, Ready: ready}
	httpSrv := &http.Server{
		Addr:              ":" + env("PORT", "8080"),
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	bg, cancelBG := context.WithCancel(context.Background())
	defer cancelBG()
	var wg sync.WaitGroup
	relay := &outbox.Relay{DB: d, Handlers: []outbox.Handler{market.Refunder{PSP: pay}}, Log: log}
	tailer := &search.Tailer{DB: d, Index: ix, Log: log}
	reg.GaugeFunc("torihiki_search_index_documents", "Live documents in the search index.", func() float64 { return float64(ix.Len()) })
	reg.GaugeFunc("torihiki_outbox_relay_lag_milliseconds", "Age of the oldest unpublished outbox event at the last poll.", func() float64 { return float64(relay.LagMillis.Load()) })
	reg.GaugeFunc("torihiki_outbox_delivered_total", "Outbox events delivered to side-effect handlers.", func() float64 { return float64(relay.Delivered.Load()) })
	reg.GaugeFunc("torihiki_search_events_applied_total", "Item events applied to this replica's index.", func() float64 { return float64(tailer.Applied.Load()) })
	reconciled := reg.Counter("torihiki_reconciled_orders_total", "Orders settled by the reconciler.", "result")

	// Profiling lives on its own listener so it is never reachable through the
	// public Service; the API mux above does not include it.
	if addr := os.Getenv("DEBUG_ADDR"); addr != "" {
		go func() {
			log.Info("pprof listening", "addr", addr)
			if err := http.ListenAndServe(addr, http.DefaultServeMux); err != nil {
				log.Warn("pprof", "err", err)
			}
		}()
	}

	// Serve health checks immediately; /readyz turns green once the index is loaded.
	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", httpSrv.Addr)
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	start := time.Now()
	cursor, n, err := search.Load(ctx, d, ix)
	if err != nil {
		return fmt.Errorf("load search index: %w", err)
	}
	tailer.Cursor = cursor
	ready.Store(true)
	log.Info("search index loaded", "documents", n, "took_ms", time.Since(start).Milliseconds())

	wg.Add(3)
	go func() { defer wg.Done(); tailer.Run(bg) }()
	go func() { defer wg.Done(); relay.Run(bg) }()
	go func() {
		defer wg.Done()
		t := time.NewTicker(max(reconcileAfter/4, time.Second))
		defer t.Stop()
		for {
			select {
			case <-bg.Done():
				return
			case <-t.C:
				p, c, err := svc.Reconcile(bg, reconcileAfter)
				if err != nil {
					log.Warn("reconcile", "err", err)
				}
				reconciled.Add(uint64(p), "paid")
				reconciled.Add(uint64(c), "cancelled")
				if p+c > 0 {
					log.Info("reconciled", "paid", p, "cancelled", c)
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errc:
		cancelBG()
		return err
	}
	// Graceful shutdown: fail readiness so the load balancer stops sending
	// traffic, finish in-flight requests, then stop background workers.
	log.Info("shutting down")
	ready.Store(false)
	shCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err = httpSrv.Shutdown(shCtx)
	cancelBG()
	wg.Wait()
	log.Info("stopped")
	return err
}
