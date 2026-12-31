package platform

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	clashy "github.com/clashkinginc/clashy.go"
	valkey "github.com/valkey-io/valkey-go"
)

const AvailabilityStateKey = "tracking:clash_availability"

// Longer than the availability controller's 45-second Valkey TTL so an active
// controller always stays authoritative, while a dead controller cannot leave
// every worker paused indefinitely after a single transient 502/503.
const defaultStaleAvailabilityGrace = 60 * time.Second

type AvailabilityState struct {
	Revision  int64     `json:"revision,omitempty"`
	Available bool      `json:"available"`
	Official  bool      `json:"official_maintenance"`
	ChangedAt time.Time `json:"changed_at"`
}

// AvailabilityGate is process-local. The first unavailable response closes it
// immediately, while the controller's Valkey heartbeat normally opens it again.
// If the controller itself stops and its Valkey heartbeat expires, the gate
// self-heals after staleGrace so transient errors never deadlock all trackers.
type AvailabilityGate struct {
	client     valkey.Client
	logger     *slog.Logger
	staleGrace time.Duration

	mu                      sync.RWMutex
	paused                  bool
	observedAt              time.Time
	pausedAt                time.Time
	controllerUnavailableAt time.Time
	pausedTime              time.Duration
	revision                int64
}

func NewAvailabilityGate(client valkey.Client) *AvailabilityGate {
	return NewAvailabilityGateWithLogger(client, nil)
}

func NewAvailabilityGateWithLogger(client valkey.Client, logger *slog.Logger) *AvailabilityGate {
	return &AvailabilityGate{
		client:     client,
		logger:     logger,
		staleGrace: defaultStaleAvailabilityGrace,
	}
}

func (g *AvailabilityGate) SetStaleGrace(grace time.Duration) {
	if g == nil || grace <= 0 {
		return
	}
	g.mu.Lock()
	g.staleGrace = grace
	g.mu.Unlock()
}

func (g *AvailabilityGate) Run(ctx context.Context) {
	if g == nil || g.client == nil {
		return
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		_ = g.refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (g *AvailabilityGate) Wait(ctx context.Context) error {
	if g == nil {
		return nil
	}
	for {
		g.mu.RLock()
		paused := g.paused
		g.mu.RUnlock()
		if !paused {
			return nil
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (g *AvailabilityGate) Observe(err error) bool {
	if g == nil || !IsClashUnavailable(err) {
		return false
	}
	g.mu.Lock()
	g.setPausedLocked(true)
	g.observedAt = time.Now().UTC()
	g.mu.Unlock()
	return true
}

func (g *AvailabilityGate) refresh(ctx context.Context) error {
	raw, err := g.client.Do(ctx, g.client.B().Get().Key(AvailabilityStateKey).Build()).ToString()
	if err != nil {
		if valkey.IsValkeyNil(err) {
			g.releaseIfControllerMissing()
		}
		return err
	}
	var state AvailabilityState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if state.Revision < g.revision {
		return nil
	}
	g.revision = state.Revision
	if !state.Available {
		g.controllerUnavailableAt = time.Now()
		g.setPausedLocked(true)
		return nil
	}
	g.controllerUnavailableAt = time.Time{}
	if g.observedAt.IsZero() || state.ChangedAt.After(g.observedAt) {
		g.setPausedLocked(false)
	}
	return nil
}

// releaseIfControllerMissing breaks a permanent freeze when the availability
// controller is stopped and its Valkey heartbeat has expired. Active maintenance
// still holds the gate closed because the controller refreshes Available=false
// every 15 seconds while it is running.
func (g *AvailabilityGate) releaseIfControllerMissing() {
	g.mu.Lock()
	if !g.paused {
		g.mu.Unlock()
		return
	}
	grace := g.staleGrace
	if grace <= 0 {
		grace = defaultStaleAvailabilityGrace
	}
	now := time.Now()
	if now.Sub(g.pausedAt) < grace {
		g.mu.Unlock()
		return
	}
	if !g.controllerUnavailableAt.IsZero() && now.Sub(g.controllerUnavailableAt) < grace {
		g.mu.Unlock()
		return
	}
	pausedFor := now.Sub(g.pausedAt).Round(time.Second)
	g.setPausedLocked(false)
	logger := g.logger
	g.mu.Unlock()
	if logger != nil {
		logger.Warn("availability controller heartbeat missing; reopening local gate", "paused_for", pausedFor.String())
	}
}

// PausedDuration counts wall time once per gate, not once per waiting worker.
// Consumers can take deltas to distinguish outage time from slow HTTP or SQL.
func (g *AvailabilityGate) PausedDuration() time.Duration {
	if g == nil {
		return 0
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	total := g.pausedTime
	if g.paused {
		total += time.Since(g.pausedAt)
	}
	return total
}

func (g *AvailabilityGate) setPausedLocked(paused bool) {
	if paused == g.paused {
		return
	}
	if paused {
		g.pausedAt = time.Now()
	} else {
		g.pausedTime += time.Since(g.pausedAt)
	}
	g.paused = paused
}

func IsClashUnavailable(err error) bool {
	var maintenance *clashy.Maintenance
	if errors.As(err, &maintenance) {
		return true
	}
	var gateway *clashy.GatewayError
	if !errors.As(err, &gateway) || gateway.HTTPException == nil {
		return false
	}
	switch gateway.Status {
	case 0, 500, 502, 503:
		return true
	default:
		return false
	}
}
