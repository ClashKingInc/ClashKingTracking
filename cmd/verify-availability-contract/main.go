// Exercise the actual availability domain with disposable SQL/Valkey and a local upstream.
package main

import (
	"clashking_tracking/internal/platform"
	"clashking_tracking/scripts"
	"context"
	"encoding/json"
	"fmt"
	clashy "github.com/clashkinginc/clashy.go"
	"github.com/jackc/pgx/v5/pgxpool"
	valkey "github.com/valkey-io/valkey-go"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"
)

func main() {
	if os.Getenv("CLASHKING_DISPOSABLE_TIMESCALE") != "1" || os.Getenv("CLASHKING_DISPOSABLE_VALKEY") != "1" {
		panic("disposable stores required")
	}
	dsn, addr := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_VALKEY_ADDR")
	if !strings.Contains(dsn, "@127.0.0.1:") || !strings.HasPrefix(addr, "127.0.0.1:") {
		panic("loopback only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	must(err)
	defer db.Close()
	cache, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{addr}})
	must(err)
	defer cache.Close()
	status, reason := 503, "inMaintenance"
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(map[string]string{"reason": reason, "message": "This backend failure mentions maintenance but is not evidence of it"})
	}))
	defer provider.Close()
	cfg := clashy.DefaultClientConfig()
	cfg.BaseURL = provider.URL
	cfg.LookupCache = false
	cfg.UpdateCache = false
	client, err := clashy.NewClient(cfg)
	must(err)
	defer client.Close()
	app := &platform.App{Config: platform.Config{TimescaleURL: dsn, RunOnce: true, DryRun: true}, Clash: client, Valkey: cache, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Stats: platform.NewTracker()}
	for _, c := range []struct {
		status   int
		reason   string
		official bool
	}{{503, "inMaintenance", true}, {503, "upstreamUnavailable", false}, {500, "unknownException", false}} {
		status, reason = c.status, c.reason
		_, err = db.Exec(ctx, "UPDATE tracking_availability SET available=true,official_started_at=NULL,observed_at=clock_timestamp()-interval '1 minute' WHERE singleton")
		must(err)
		must(scripts.NewAvailabilityDomain().Run(ctx, app))
		var official bool
		must(db.QueryRow(ctx, "SELECT official_started_at IS NOT NULL FROM tracking_availability WHERE singleton").Scan(&official))
		if official != c.official {
			panic(fmt.Sprintf("%d %s classified official=%v", status, reason, official))
		}
	}

	// Verify AvailabilityGate stays paused during active controller outage,
	// reopens on controller recovery, and self-heals if the controller heartbeat
	// expires (preventing a stopped Availability container from freezing all trackers).
	gate := platform.NewAvailabilityGate(cache)
	gate.SetStaleGrace(1500 * time.Millisecond)
	gateCtx, stopGate := context.WithCancel(ctx)
	gateDone := make(chan struct{})
	go func() { defer close(gateDone); gate.Run(gateCtx) }()

	// 1) Controller reports maintenance -> gate must remain paused.
	status, reason = 503, "inMaintenance"
	_, err = db.Exec(ctx, "UPDATE tracking_availability SET available=true,official_started_at=NULL,observed_at=clock_timestamp()-interval '1 minute' WHERE singleton")
	must(err)
	must(scripts.NewAvailabilityDomain().Run(ctx, app))
	waitUntil(ctx, 5*time.Second, "gate did not pause on controller maintenance", func() bool {
		return gate.PausedDuration() > 0
	})
	// 2) Controller reports recovery -> gate must reopen promptly.
	status, reason = 200, ""
	_, err = db.Exec(ctx, "UPDATE tracking_availability SET observed_at=clock_timestamp()-interval '1 minute' WHERE singleton")
	must(err)
	must(scripts.NewAvailabilityDomain().Run(ctx, app))
	waitGateOpen(ctx, gate, 5*time.Second, "gate did not reopen on controller recovery")

	// 3) Controller heartbeat disappears (expired Valkey key) and a worker sees a
	// transient 502 -> gate must reopen after staleGrace instead of deadlocking.
	must(cache.Do(ctx, cache.B().Del().Key(platform.AvailabilityStateKey).Build()).Error())
	if !gate.Observe(&clashy.GatewayError{HTTPException: &clashy.HTTPException{Status: 502, Reason: "Gateway Error"}}) {
		panic("gate did not observe transient 502")
	}
	waitGateOpen(ctx, gate, 5*time.Second, "gate deadlocked when controller heartbeat was missing")
	stopGate()
	<-gateDone

	fmt.Println("PASS actual availability domain: confirmed maintenance, generic 503, misleading 500 messages, and missing-controller gate self-healing")
}

func waitUntil(ctx context.Context, timeout time.Duration, msg string, check func() bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		select {
		case <-ctx.Done():
			panic(msg + ": context canceled")
		case <-time.After(50 * time.Millisecond):
		}
	}
	panic(msg)
}

func waitGateOpen(ctx context.Context, gate *platform.AvailabilityGate, timeout time.Duration, msg string) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := gate.Wait(waitCtx); err != nil {
		panic(fmt.Sprintf("%s: %v", msg, err))
	}
}
func must(err error) {
	if err != nil {
		panic(err)
	}
}
