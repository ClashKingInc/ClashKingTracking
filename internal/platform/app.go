package platform

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	clashy "github.com/clashkinginc/clashy.go"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	valkey "github.com/valkey-io/valkey-go"
)

const (
	startupRetryMaxWait     = 3 * time.Minute
	startupRetryInitialWait = time.Second
	startupRetryMaxBackoff  = 5 * time.Second
)

type Domain interface {
	Name() string
	Run(context.Context, *App) error
}

type App struct {
	Config       Config
	Logger       *slog.Logger
	Valkey       valkey.Client
	Clash        *clashy.Client
	Stats        *Tracker
	StatsWriter  *TimescaleStatsWriter
	Availability *AvailabilityGate
	Errors       ErrorReporter
}

func New(ctx context.Context, cfg Config) (*App, error) {
	statsDSN := cfg.TimescaleURL
	if cfg.TimescaleURL != "" {
		var err error
		statsDSN, err = cfg.DatabasePools.connectionString(cfg.TimescaleURL, cfg.Script, true)
		if err != nil {
			return nil, err
		}
		cfg.TimescaleURL, err = cfg.DatabasePools.connectionString(cfg.TimescaleURL, cfg.Script, false)
		if err != nil {
			return nil, err
		}
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if needsClashClient(cfg) && cfg.ProxyURL == "" {
		return nil, errors.New("proxy_url is required when Clash-backed domains are enabled")
	}
	var valkeyClient valkey.Client
	var err error
	if cfg.ValkeyAddr != "" {
		valkeyClient, err = retryStartupDependency(ctx, cfg.RunOnce, logger, "valkey", func(attemptCtx context.Context) (valkey.Client, error) {
			client, dialErr := valkey.NewClient(valkey.ClientOption{
				InitAddress:  []string{cfg.ValkeyAddr},
				Password:     cfg.ValkeyPassword,
				DisableCache: true,
			})
			if dialErr != nil {
				return nil, dialErr
			}
			pingCtx, cancel := context.WithTimeout(attemptCtx, 5*time.Second)
			defer cancel()
			if pingErr := client.Do(pingCtx, client.B().Ping().Build()).Error(); pingErr != nil {
				client.Close()
				return nil, pingErr
			}
			return client, nil
		})
		if err != nil {
			return nil, err
		}
	}
	stats := NewTracker()
	var statsWriter *TimescaleStatsWriter
	if shouldPersistStats(cfg) {
		statsWriter, err = retryStartupDependency(ctx, cfg.RunOnce, logger, "timescale", func(attemptCtx context.Context) (*TimescaleStatsWriter, error) {
			return NewTimescaleStatsWriter(attemptCtx, statsDSN, stats, cfg.Script, time.Duration(cfg.StatsTimescaleFlushSeconds)*time.Second)
		})
		if err != nil {
			if valkeyClient != nil {
				valkeyClient.Close()
			}
			return nil, err
		}
	} else if !cfg.MockDB && !cfg.DryRun && cfg.TimescaleURL != "" {
		_, err = retryStartupDependency(ctx, cfg.RunOnce, logger, "timescale", func(attemptCtx context.Context) (struct{}, error) {
			pool, poolErr := pgxpool.New(attemptCtx, cfg.TimescaleURL)
			if poolErr != nil {
				return struct{}{}, poolErr
			}
			defer pool.Close()
			pingCtx, cancel := context.WithTimeout(attemptCtx, 5*time.Second)
			defer cancel()
			return struct{}{}, pool.Ping(pingCtx)
		})
		if err != nil {
			if valkeyClient != nil {
				valkeyClient.Close()
			}
			return nil, err
		}
	}
	var clashClient *clashy.Client
	if needsClashClient(cfg) {
		proxyLimit := proxyConnectionLimit(cfg)
		clashConfig := clashy.DefaultClientConfig()
		clashConfig.BaseURL = cfg.ProxyURL
		clashConfig.ThrottleLimit = proxyLimit
		clashConfig.LookupCache = false
		clashConfig.UpdateCache = false
		clashConfig.MaxBaseURLConns = proxyLimit
		clashClient, err = clashy.NewClient(clashConfig)
		if err != nil {
			if valkeyClient != nil {
				valkeyClient.Close()
			}
			if statsWriter != nil {
				statsWriter.Close()
			}
			return nil, err
		}
	}
	reporter, err := newErrorReporter(cfg)
	if err != nil {
		if valkeyClient != nil {
			valkeyClient.Close()
		}
		if clashClient != nil {
			_ = clashClient.Close()
		}
		if statsWriter != nil {
			statsWriter.Close()
		}
		return nil, err
	}
	app := &App{
		Config:       cfg,
		Logger:       logger,
		Valkey:       valkeyClient,
		Clash:        clashClient,
		Stats:        stats,
		StatsWriter:  statsWriter,
		Availability: NewAvailabilityGateWithLogger(valkeyClient, logger),
		Errors:       reporter,
	}
	return app, nil
}

func (a *App) Close(ctx context.Context) error {
	if a.Valkey != nil {
		a.Valkey.Close()
	}
	if a.Clash != nil {
		_ = a.Clash.Close()
	}
	if a.StatsWriter != nil {
		a.StatsWriter.Close()
	}
	if a.Errors != nil {
		return a.Errors.Close(ctx)
	}
	return nil
}

func Run(ctx context.Context, app *App, domains []Domain) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Background users of shared clients must exit before App.Close releases them.
	var background sync.WaitGroup
	defer func() { cancel(); background.Wait() }()
	if app.StatsWriter != nil {
		background.Add(1)
		go func() { defer background.Done(); app.StatsWriter.Run(runCtx, app.Logger) }()
	}
	if app.Availability != nil {
		background.Add(1)
		go func() { defer background.Done(); app.Availability.Run(runCtx) }()
	}
	var wg sync.WaitGroup
	errCh := make(chan error, len(domains))
	for _, domain := range domains {
		domain := domain
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := domain.Run(runCtx, app); err != nil && !errors.Is(err, context.Canceled) {
				wrapped := fmt.Errorf("%s: %w", domain.Name(), err)
				if app.Errors != nil {
					app.Errors.Capture(wrapped, map[string]string{"script": app.Config.Script, "domain": domain.Name()})
				}
				errCh <- wrapped
			}
		}()
	}

	go func() {
		wg.Wait()
		close(errCh)
	}()

	var firstErr error
	for err := range errCh {
		if err != nil && firstErr == nil {
			firstErr = err
			cancel()
		}
	}
	return firstErr
}

func shouldPersistStats(cfg Config) bool {
	return !cfg.MockDB && !cfg.DryRun && cfg.TimescaleURL != "" && cfg.StatsTimescaleFlushSeconds > 0
}

func proxyConnectionLimit(cfg Config) int {
	rate := max(
		cfg.GlobalClanPriorityRequestsPerSecond+cfg.GlobalClanNonPriorityRequestsPerSecond,
		cfg.BattlelogRequestsPerSecond,
		cfg.BattlelogPriorityRequestsPerSecond,
		cfg.WarDiscoveryActiveRequestsPerSecond+cfg.WarDiscoveryDormantRequestsPerSecond,
		cfg.CWLRequestsPerSecond+cfg.CWLWarRequestsPerSecond,
		cfg.WarArchiveRequestsPerSecond,
		cfg.TrackedClanRequestsPerSecond,
		cfg.TrackedPlayerRequestsPerSecond,
		cfg.BasicPlayerRequestsPerSecond,
		cfg.ScheduledRequestsPerSecond,
		cfg.ReminderRequestsPerSecond,
	)
	if rate <= 0 {
		return 100
	}
	return rate * 3
}

func needsClashClient(cfg Config) bool {
	switch cfg.Script {
	case "discord-delivery":
		return true
	case "globalclans", "trackedplayers", "basicplayers", "trackedclans", "war-discovery", "cwl", "war-archiver", "capital", "reminders", "availability", "scheduled", "battlelogs", "leaderboards", "notifications":
		return true
	default:
		return false
	}
}

// retryStartupDependency waits for TimescaleDB or Valkey to finish booting on a
// host reboot instead of exiting immediately. Without this backoff, containers
// burn through Coolify's 10-restart crash-loop threshold during a ~60s Postgres
// WAL recovery window and get permanently stopped.
func retryStartupDependency[T any](ctx context.Context, runOnce bool, logger *slog.Logger, name string, connect func(context.Context) (T, error)) (T, error) {
	var zero T
	deadline := time.Now().Add(startupRetryMaxWait)
	backoff := startupRetryInitialWait
	for attempt := 1; ; attempt++ {
		val, err := connect(ctx)
		if err == nil {
			if attempt > 1 && logger != nil {
				logger.Info("startup dependency became ready", "dependency", name, "attempts", attempt)
			}
			return val, nil
		}
		if runOnce || !isRetryableStartupError(err) || time.Now().After(deadline) || ctx.Err() != nil {
			return zero, err
		}
		if logger != nil && (attempt == 1 || attempt%5 == 0) {
			logger.Warn("waiting for startup dependency", "dependency", name, "attempt", attempt, "backoff", backoff.String(), "err", err)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, ctx.Err()
		case <-timer.C:
		}
		if backoff < startupRetryMaxBackoff {
			backoff = min(backoff*2, startupRetryMaxBackoff)
		}
	}
}

func isRetryableStartupError(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "57P03", "57P01", "57P02", "08000", "08001", "08006":
			return true
		default:
			return false
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, token := range []string{
		"connection refused",
		"server misbehaving",
		"no such host",
		"starting up",
		"not yet accepting connections",
		"loading ",
		"connection reset by peer",
		"broken pipe",
		"unexpected eof",
	} {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}
