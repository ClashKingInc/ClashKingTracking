package scripts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"clashking_tracking/internal/platform"
	"clashking_tracking/internal/utils"

	clashy "github.com/clashkinginc/clashy.go"
	"github.com/jackc/pgx/v5/pgxpool"
	valkey "github.com/valkey-io/valkey-go"
)

type trackedClanFetchFunc[T any] func(context.Context, string) (*T, error)

type TrackedItem[T any] struct {
	Group   string
	Kind    string
	Tag     string
	Current *T
	Raw     []byte
}

const (
	trackedClansDomainName = "trackedclans"
	cwlGroupRefreshPeriod  = 15 * time.Minute
)

type trackedClansDomain struct {
	targetsMu        sync.RWMutex
	targets          []trackedClanTarget
	activeCWLMu      sync.RWMutex
	activeCWL        map[string]struct{}
	snapshots        trackedClanSnapshotStore
	snapshotPrefix   string
	cwlStateSnapshot string
	store            trackedClanStore
}

type trackedClanTarget struct {
	Tag              string
	ClanEvents       bool
	WarEvents        bool
	PublishWarEvents bool
}

func NewTrackedClansDomain() platform.Domain {
	return &trackedClansDomain{
		activeCWL: make(map[string]struct{}),
		snapshots: &memoryTrackedClanSnapshotStore{
			values: make(map[string][]byte),
		},
	}
}

func (d *trackedClansDomain) Name() string { return trackedClansDomainName }

func (d *trackedClansDomain) Run(ctx context.Context, app *platform.App) error {
	if err := validateTrackedClansConfig(app.Config); err != nil {
		return err
	}
	store, err := newTrackedClanStore(ctx, app)
	if err != nil {
		return err
	}
	defer store.Close()
	d.store = store
	targets, err := store.ListTargets(ctx)
	if err != nil {
		return err
	}
	d.replaceTargets(app, targets)
	d.snapshots = newTrackedClanSnapshotStore(app)
	d.snapshotPrefix = app.Config.TrackedClanSnapshotPrefix
	d.cwlStateSnapshot = app.Config.TrackedClanCWLStateSnapshot

	rateLimit := app.Config.TrackedClanRequestsPerSecond
	limiter, err := newTrackingLimiter(rateLimit)
	if err != nil {
		return err
	}
	trackerCtx, stopTrackers := context.WithCancel(ctx)
	defer stopTrackers()
	errCh := make(chan error, 3)
	go func() {
		errCh <- runTrackedClanTracker(trackerCtx, app, d, "clans", "clan", fetchClan(app), d.handleClanChange, limiter, rateLimit)
	}()
	go func() {
		errCh <- runTrackedClanTracker(trackerCtx, app, d, "wars", "war", fetchWar(app), d.handleWarChange, limiter, rateLimit)
	}()
	go func() {
		errCh <- d.runCWLLoop(trackerCtx, app, limiter)
	}()
	refreshDone := make(chan struct{})
	go func() { defer close(refreshDone); d.runTargetRefreshLoop(trackerCtx, app, store) }()
	defer func() { stopTrackers(); <-refreshDone }()
	firstErr := <-errCh
	stopTrackers()
	for range 2 {
		<-errCh
	}
	return firstErr
}

func validateTrackedClansConfig(cfg platform.Config) error {
	if cfg.TrackedClanRequestsPerSecond <= 0 {
		return errors.New("trackedclans.requests_per_second must be greater than zero")
	}
	if cfg.TrackedClanTargetRefreshSeconds <= 0 {
		return errors.New("trackedclans.target_refresh_seconds must be greater than zero")
	}
	if cfg.TrackedClanSnapshotPrefix == "" {
		return errors.New("trackedclans.snapshot_prefix is required")
	}
	if cfg.TrackedClanCWLStateSnapshot == "" {
		return errors.New("trackedclans.cwl_state_snapshot is required")
	}
	if !cfg.DryRun && !cfg.MockDB && cfg.TimescaleURL == "" {
		return errors.New("TIMESCALE_* connection variables are required for trackedclans server_clans targets")
	}
	if !cfg.DryRun && !cfg.MockDB && cfg.ValkeyAddr == "" {
		return errors.New("valkey_addr is required for trackedclans snapshots")
	}
	if !cfg.DryRun && !cfg.MockDB && cfg.EventStreamName == "" {
		return errors.New("events.stream is required for trackedclans event publishing")
	}
	return nil
}

type raidReminder struct {
	ID               string
	ServerID         string
	ClanTag          string
	ChannelID        string
	ThreadID         string
	TriggerTime      string
	MinutesRemaining int
	CustomText       string
	TownHalls        []int
	Roles            []string
	WarTypes         []string
	AttackThreshold  int
}

func (r raidReminder) eventData() map[string]any {
	return map[string]any{
		"id":                r.ID,
		"server_id":         r.ServerID,
		"type_name":         "Clan Capital",
		"clan_tag":          r.ClanTag,
		"channel_id":        r.ChannelID,
		"thread_id":         r.ThreadID,
		"trigger_time":      r.TriggerTime,
		"minutes_remaining": r.MinutesRemaining,
		"custom_text":       r.CustomText,
		"town_halls":        r.TownHalls,
		"roles":             r.Roles,
		"war_types":         r.WarTypes,
		"trigger_threshold": r.AttackThreshold,
	}
}

type trackedClanStore interface {
	ListTargets(context.Context) ([]trackedClanTarget, error)
	UpsertCurrentWar(context.Context, string, clashy.ClanWar, string) (string, error)
	Close()
}

type timescaleTrackedClanStore struct {
	pool *pgxpool.Pool
}

func newTrackedClanStore(ctx context.Context, app *platform.App) (trackedClanStore, error) {
	if app.Config.MockDB || app.Config.DryRun || app.Config.TimescaleURL == "" {
		return memoryTrackedClanStore{}, nil
	}
	pool, err := pgxpool.New(ctx, app.Config.TimescaleURL)
	if err != nil {
		return nil, err
	}
	return &timescaleTrackedClanStore{pool: pool}, nil
}

func (s *timescaleTrackedClanStore) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

func (s *timescaleTrackedClanStore) UpsertCurrentWar(ctx context.Context, sourceTag string, war clashy.ClanWar, warTag string) (string, error) {
	ingest, err := buildWarIngest(war, sourceTag, false, warTag, "", 0)
	if err != nil || len(ingest.Schedules) == 0 {
		return "", err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	if err := upsertWarSchedules(ctx, tx, ingest.Schedules); err != nil {
		return "", err
	}
	if err := upsertPlayerTimers(ctx, tx, ingest.PlayerTimers); err != nil {
		return "", err
	}
	if err := advancePlayerActivity(ctx, tx, ingest.PlayerActivity); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return ingest.Schedules[0].ScheduleKey, nil
}

func (s *timescaleTrackedClanStore) ListTargets(ctx context.Context) ([]trackedClanTarget, error) {
	rows, err := s.pool.Query(ctx, trackedClanTargetsSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []trackedClanTarget
	for rows.Next() {
		var target trackedClanTarget
		if err := rows.Scan(&target.Tag, &target.ClanEvents, &target.WarEvents, &target.PublishWarEvents); err != nil {
			return nil, err
		}
		out = append(out, target)
	}
	return out, rows.Err()
}

// Active configured clans must have snapshots even when they only use player
// logs: trackedplayers obtains its TH9+ membership from these snapshots.
const trackedClanTargetsSQL = `
			SELECT tag,
			       bool_or(kind = 'clan') AS clan_events,
			       bool_or(kind IN ('war_event', 'war_reminder')) AS war_events,
			       bool_or(kind = 'war_event') AS publish_war_events
			FROM (
				SELECT tracked_clan.tag, 'clan' AS kind
				FROM server_clans tracked_clan
				JOIN servers server ON server.id = tracked_clan.server_id
				WHERE server.last_command_at >= now() - interval '90 days'
				  AND tracked_clan.tag <> ''
				UNION
				SELECT log.clan_tag AS tag,
				       CASE WHEN log.type IN ('war_log', 'war_panel', 'cwl_lineup_change_log') THEN 'war_event' ELSE 'clan' END AS kind
				FROM server_logs log
				JOIN servers server ON server.id = log.server_id
				WHERE server.last_command_at >= now() - interval '90 days'
				  AND log.disabled = false
				  AND log.clan_tag <> ''
				  AND log.type IN ('join_log', 'leave_log', 'donation_log', 'role_change', 'clan_achievement_log', 'clan_requirements_log', 'clan_description_log', 'ban_alert', 'war_log', 'war_panel', 'cwl_lineup_change_log')
				UNION
				SELECT reminder.clan_tag AS tag, 'war_reminder' AS kind
				FROM reminders reminder
				JOIN servers server ON server.id = reminder.server_id
				WHERE server.last_command_at >= now() - interval '90 days'
				  AND reminder.type_name = 'War'
				  AND reminder.clan_tag <> ''
				UNION
				SELECT c.tag, 'war_event' AS kind FROM server_clans c JOIN servers s ON s.id=c.server_id WHERE c.war_events_enabled AND s.left_at IS NULL
                UNION
                SELECT target.target, 'clan' AS kind
                FROM autoboard_targets target JOIN autoboards board ON board.id=target.autoboard_id
                JOIN servers server ON server.id=board.server_id
                WHERE board.enabled AND board.board_type='donations' AND board.target_scope='custom'
                  AND server.left_at IS NULL AND server.last_command_at >= now() - interval '90 days'
                UNION
				SELECT tag, 'war_event' AS kind FROM clan_notification_tracking WHERE war_tracked
			) targets
			GROUP BY tag
			ORDER BY tag
		`

type memoryTrackedClanStore struct {
	tags []string
}

func (s memoryTrackedClanStore) Close() {}

func (s memoryTrackedClanStore) ListTargets(context.Context) ([]trackedClanTarget, error) {
	out := make([]trackedClanTarget, 0, len(s.tags))
	for _, tag := range s.tags {
		out = append(out, trackedClanTarget{Tag: tag, ClanEvents: true, WarEvents: true, PublishWarEvents: true})
	}
	return out, nil
}

func (memoryTrackedClanStore) UpsertCurrentWar(_ context.Context, sourceTag string, war clashy.ClanWar, warTag string) (string, error) {
	ingest, err := buildWarIngest(war, sourceTag, false, warTag, "", 0)
	if err != nil || len(ingest.Schedules) == 0 {
		return "", err
	}
	return ingest.Schedules[0].ScheduleKey, nil
}

func (d *trackedClansDomain) targetTags(group string) []string {
	d.targetsMu.RLock()
	defer d.targetsMu.RUnlock()
	var out []string
	for _, target := range d.targets {
		if (group == "clans" && target.ClanEvents) || (group == "wars" && target.WarEvents) {
			out = append(out, target.Tag)
		}
	}
	return out
}

func (d *trackedClansDomain) replaceTargets(app *platform.App, targets []trackedClanTarget) {
	d.targetsMu.Lock()
	d.targets = append(d.targets[:0], targets...)
	d.targetsMu.Unlock()
	app.Stats.SetTrackingTargets(trackingProgressName(trackedClansDomainName, "clans"), len(d.targetTags("clans")))
	app.Stats.SetTrackingTargets(trackingProgressName(trackedClansDomainName, "wars"), len(d.targetTags("wars")))
}

func (d *trackedClansDomain) publishesWarEvents(tag string) bool {
	d.targetsMu.RLock()
	defer d.targetsMu.RUnlock()
	for _, target := range d.targets {
		if target.Tag == tag {
			return target.PublishWarEvents
		}
	}
	return false
}

func (d *trackedClansDomain) setCWLActive(tag string, active bool) {
	d.activeCWLMu.Lock()
	defer d.activeCWLMu.Unlock()
	if d.activeCWL == nil {
		d.activeCWL = make(map[string]struct{})
	}
	if active {
		d.activeCWL[tag] = struct{}{}
		return
	}
	delete(d.activeCWL, tag)
}

func (d *trackedClansDomain) isCWLActive(tag string) bool {
	d.activeCWLMu.RLock()
	defer d.activeCWLMu.RUnlock()
	_, active := d.activeCWL[tag]
	return active
}

func (d *trackedClansDomain) runTargetRefreshLoop(ctx context.Context, app *platform.App, source trackedClanStore) {
	interval := time.Duration(app.Config.TrackedClanTargetRefreshSeconds) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		targets, err := source.ListTargets(ctx)
		if err != nil {
			app.Logger.Error("tracked clan target refresh failed", "err", err)
			app.Stats.SetReady(trackedClansDomainName, false, err.Error())
			continue
		}
		d.replaceTargets(app, targets)
		app.Logger.Info("refreshed tracked clan targets", "count", len(targets))
	}
}

func runTrackedClanTracker[T any](
	ctx context.Context,
	app *platform.App,
	domain *trackedClansDomain,
	group string,
	kind string,
	fetch trackedClanFetchFunc[T],
	handle func(context.Context, *platform.App, TrackedItem[T]) error,
	limiter *clashy.Limiter,
	rateLimit int,
) error {
	progressName := trackingProgressName(trackedClansDomainName, group)
	for {
		tags := domain.targetTags(group)
		if group == "wars" {
			eligible := make([]string, 0, len(tags))
			for _, tag := range tags {
				if !domain.isCWLActive(tag) {
					eligible = append(eligible, tag)
				}
			}
			// With every clan in CWL, an all-skipped regular loop would spin
			// without ever acquiring the shared request limiter.
			tags = eligible
		}
		if len(tags) == 0 {
			if err := sleepOrDone(ctx, time.Second); err != nil {
				return err
			}
			continue
		}
		if err := runBounded(ctx, platform.RequestConcurrency(rateLimit), tags, func(workerCtx context.Context, tag string) error {
			// The regular current-war endpoint cannot return a useful regular war
			// while this clan is in CWL. The tagged CWL loop owns it until the
			// league finishes, avoiding one guaranteed-empty request per pass.
			if group == "wars" && domain.isCWLActive(tag) {
				app.Stats.RecordTrackedTarget(progressName)
				return nil
			}
			return processTrackedClanTarget(workerCtx, app, group, kind, tag, fetch, handle, limiter, progressName)
		}); err != nil {
			return err
		}
	}
}

func processTrackedClanTarget[T any](
	ctx context.Context,
	app *platform.App,
	group string,
	kind string,
	tag string,
	fetch trackedClanFetchFunc[T],
	handle func(context.Context, *platform.App, TrackedItem[T]) error,
	limiter *clashy.Limiter,
	progressName string,
) error {
	current, err := retryLimitedClashFetch(ctx, app, limiter, func(fetchCtx context.Context) (*T, error) {
		start := time.Now()
		current, err := fetch(fetchCtx, tag)
		app.Stats.RecordRequest(progressName, time.Since(start), err)
		return current, err
	})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A single private, throttled, or temporarily unavailable clan is
		// retried on the next pass. Process-wide availability failures remain
		// held at the shared gate, while SQL/snapshot/event errors from handle
		// still stop the process.
		app.Logger.Error("tracked clan fetch failed", "group", group, "tag", tag, "err", err)
		app.Stats.SetReady(trackedClansDomainName, false, err.Error())
		return nil
	}
	var raw []byte
	if current != nil {
		raw = jsonBytes(current)
	}
	if err := handle(ctx, app, TrackedItem[T]{
		Group:   group,
		Kind:    kind,
		Tag:     tag,
		Current: current,
		Raw:     raw,
	}); err != nil {
		return err
	}
	// Unchanged snapshots are successful polls too. Clear a prior upstream
	// error only after snapshot/storage/event work succeeds, not on HTTP alone.
	app.Stats.SetReady(progressName, true, "")
	app.Stats.SetReady(trackedClansDomainName, true, "")
	app.Stats.RecordTrackedTarget(progressName)
	return nil
}

func fetchClan(app *platform.App) trackedClanFetchFunc[clashy.Clan] {
	return func(ctx context.Context, tag string) (*clashy.Clan, error) {
		return app.Clash.GetClan(ctx, tag)
	}
}

func fetchWar(app *platform.App) trackedClanFetchFunc[clashy.ClanWar] {
	return func(ctx context.Context, tag string) (*clashy.ClanWar, error) {
		war, err := app.Clash.GetClanWar(ctx, tag)
		if closedWarLogResponse(err) {
			return nil, nil
		}
		return war, err
	}
}

func closedWarLogResponse(err error) bool {
	if err == nil {
		return false
	}
	var forbidden *clashy.Forbidden
	if errors.As(err, &forbidden) {
		return true
	}
	var notFound *clashy.NotFound
	return errors.As(err, &notFound)
}

func (d *trackedClansDomain) handleClanChange(ctx context.Context, app *platform.App, item TrackedItem[clashy.Clan]) error {
	if item.Current == nil {
		return nil
	}
	previous, raw, hasPrevious, changed, err := loadTrackedClanSnapshotChange(ctx, d.snapshots, d.snapshotPrefix, "clan", item.Tag, *item.Current, item.Raw)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	if hasPrevious && previous != nil {
		app.Stats.SetReady(trackedClansDomainName, true, "")
		if err := queueClanRoleRefreshes(ctx, d.store, *previous, *item.Current); err != nil {
			return err
		}
		joined, left := trackedClanMemberChanges(*previous, *item.Current)
		for _, member := range joined {
			if err := app.PublishEvent(ctx, platform.Event{Topic: "clan", ClanTag: item.Tag, Value: map[string]any{
				"type": "member_join", "member": member, "clan": json.RawMessage(raw),
			}}); err != nil {
				return err
			}
		}
		for _, member := range left {
			if err := app.PublishEvent(ctx, platform.Event{Topic: "clan", ClanTag: item.Tag, Value: map[string]any{
				"type": "member_leave", "member": member, "clan": json.RawMessage(raw),
			}}); err != nil {
				return err
			}
		}
		for _, event := range trackedClanLogChanges(*previous, *item.Current) {
			if err := app.PublishEvent(ctx, event); err != nil {
				return err
			}
		}
	}
	return d.snapshots.StoreRaw(ctx, trackedClanSnapshotKey(d.snapshotPrefix, "clan", item.Tag), raw)
}

func trackedClanMemberChanges(previous, current clashy.Clan) (joined, left []clashy.ClanMember) {
	previousByTag := make(map[string]clashy.ClanMember, len(previous.Members))
	currentByTag := make(map[string]clashy.ClanMember, len(current.Members))
	for _, member := range previous.Members {
		previousByTag[member.Tag] = member
	}
	for _, member := range current.Members {
		currentByTag[member.Tag] = member
		if _, exists := previousByTag[member.Tag]; !exists {
			joined = append(joined, member)
		}
	}
	for _, member := range previous.Members {
		if _, exists := currentByTag[member.Tag]; !exists {
			left = append(left, member)
		}
	}
	return joined, left
}

func (d *trackedClansDomain) handleWarChange(ctx context.Context, app *platform.App, item TrackedItem[clashy.ClanWar]) error {
	if item.Current == nil {
		return nil
	}
	current := *item.Current
	if current.Type() == "cwl" {
		return nil
	}
	previous, raw, hasPrevious, changed, err := loadTrackedClanSnapshotChange(ctx, d.snapshots, d.snapshotPrefix, "war", item.Tag, current, item.Raw)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}
	scheduleKey, err := d.store.UpsertCurrentWar(ctx, item.Tag, current, "")
	if err != nil {
		return err
	}
	if scheduleKey != "" {
		if err := app.PublishEvent(ctx, platform.Event{Topic: "war_schedule", ClanTag: item.Tag, Value: map[string]any{
			"type": "war_available", "schedule_key": scheduleKey,
		}}); err != nil {
			return err
		}
	}
	// The official notInWar response has no clan or identity. Store that
	// snapshot, but never publish it as a newly started war.
	validWar := current.Clan != nil && current.Opponent != nil && current.Clan.Tag != "" && current.Opponent.Tag != "" &&
		(current.State == "preparation" || current.State == "inWar" || current.State == "warEnded")
	if validWar && hasPrevious && d.publishesWarEvents(item.Tag) {
		app.Stats.SetReady(trackedClansDomainName, true, "")
		if previous != nil {
			warPayload := json.RawMessage(raw)
			base := map[string]any{
				"clan_tag": item.Tag, "opponent_tag": warOpponentTag(current, item.Tag),
				"war_type": current.Type(), "war_role": "battle", "panel_target": true,
				"war": warPayload,
			}
			if !sameWarIdentity(*previous, current) {
				base["type"] = "new_war"
				if err := app.PublishEvent(ctx, platform.Event{
					Topic:   "war",
					ClanTag: item.Tag,
					Value:   base,
				}); err != nil {
					return err
				}
			} else {
				if attacks := newWarAttacks(*previous, current); len(attacks) > 0 {
					attackEvent := cloneAnyMap(base)
					attackEvent["type"] = "new_attacks"
					attackEvent["attacks"] = attacks
					if err := app.PublishEvent(ctx, platform.Event{
						Topic:   "war",
						ClanTag: item.Tag,
						Value:   attackEvent,
					}); err != nil {
						return err
					}
				}
				if previous.State != current.State {
					stateEvent := cloneAnyMap(base)
					stateEvent["type"] = "war_state"
					stateEvent["previous_war"] = json.RawMessage(jsonBytes(previous))
					if err := app.PublishEvent(ctx, platform.Event{
						Topic:   "war",
						ClanTag: item.Tag,
						Value:   stateEvent,
					}); err != nil {
						return err
					}
				}
			}
		}
	}
	return d.snapshots.StoreRaw(ctx, trackedClanSnapshotKey(d.snapshotPrefix, "war", item.Tag), raw)
}

type trackedClanSnapshotStore interface {
	LoadRaw(context.Context, string) ([]byte, bool, error)
	StoreRaw(context.Context, string, []byte) error
}

type valkeyTrackedClanSnapshotStore struct {
	client valkey.Client
}

type memoryTrackedClanSnapshotStore struct {
	mu     sync.Mutex
	values map[string][]byte
}

func newTrackedClanSnapshotStore(app *platform.App) trackedClanSnapshotStore {
	if app.Valkey != nil {
		return valkeyTrackedClanSnapshotStore{client: app.Valkey}
	}
	return &memoryTrackedClanSnapshotStore{values: make(map[string][]byte)}
}

func (s valkeyTrackedClanSnapshotStore) LoadRaw(ctx context.Context, key string) ([]byte, bool, error) {
	value, err := s.client.Do(ctx, s.client.B().Get().Key(key).Build()).ToString()
	if err != nil {
		if valkey.IsValkeyNil(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, err := utils.Decompress([]byte(value))
	if err != nil {
		return nil, false, err
	}
	return raw, true, nil
}

func (s valkeyTrackedClanSnapshotStore) StoreRaw(ctx context.Context, key string, raw []byte) error {
	return s.client.Do(ctx, s.client.B().Set().
		Key(key).
		Value(valkey.BinaryString(utils.Compress(raw))).
		Build(),
	).Error()
}

func (s *memoryTrackedClanSnapshotStore) LoadRaw(_ context.Context, key string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.values[key]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), raw...), true, nil
}

func (s *memoryTrackedClanSnapshotStore) StoreRaw(_ context.Context, key string, raw []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[key] = append([]byte(nil), raw...)
	return nil
}

func trackedClanSnapshotKey(prefix, kind, tag string) string {
	return prefix + kind + ":" + tag
}

func loadTrackedClanSnapshotChange[T any](
	ctx context.Context,
	store trackedClanSnapshotStore,
	prefix string,
	kind string,
	tag string,
	current T,
	raw []byte,
) (*T, []byte, bool, bool, error) {
	if len(raw) == 0 {
		raw = jsonBytes(current)
	}
	key := trackedClanSnapshotKey(prefix, kind, tag)
	previousRaw, hasPrevious, err := store.LoadRaw(ctx, key)
	if err != nil {
		return nil, raw, false, false, err
	}
	if hasPrevious && bytes.Equal(previousRaw, raw) {
		return nil, raw, true, false, nil
	}
	var previous *T
	if hasPrevious {
		var decoded T
		if err := json.Unmarshal(previousRaw, &decoded); err == nil {
			previous = &decoded
		}
	}
	return previous, raw, hasPrevious, true, nil
}

func loadTrackedClanSnapshot[T any](ctx context.Context, store trackedClanSnapshotStore, prefix, kind, tag string) (*T, []byte, bool, error) {
	raw, ok, err := store.LoadRaw(ctx, trackedClanSnapshotKey(prefix, kind, tag))
	if err != nil || !ok {
		return nil, raw, ok, err
	}
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, raw, true, err
	}
	return &value, raw, true, nil
}

func sameWarIdentity(left, right clashy.ClanWar) bool {
	return warIdentity(left) == warIdentity(right)
}

func warIdentity(war clashy.ClanWar) string {
	if war.PreparationStartTime == nil {
		return ""
	}
	clanTag, opponentTag := "", ""
	if war.Clan != nil {
		clanTag = war.Clan.Tag
	}
	if war.Opponent != nil {
		opponentTag = war.Opponent.Tag
	}
	return clanTag + ":" + opponentTag + ":" + war.PreparationStartTime.RawTime
}

func newWarAttacks(previous, current clashy.ClanWar) []clashy.WarAttack {
	seen := make(map[string]struct{})
	for _, attack := range previous.Attacks() {
		seen[warAttackKey(attack)] = struct{}{}
	}
	var out []clashy.WarAttack
	for _, attack := range current.Attacks() {
		if _, ok := seen[warAttackKey(attack)]; !ok {
			out = append(out, attack)
		}
	}
	return out
}

func warAttackKey(attack clashy.WarAttack) string {
	return attack.AttackerTag + ":" + attack.DefenderTag + ":" + strconv.Itoa(attack.Order)
}

func raidMissingMembers(clan clashy.Clan, raid clashy.RaidLogEntry, reminder raidReminder) []map[string]any {
	threshold := reminder.AttackThreshold
	roles := reminder.Roles
	townHalls := reminder.TownHalls
	raidMembers := make(map[string]clashy.RaidMember)
	for _, member := range raid.Members {
		raidMembers[member.Tag] = member
	}
	var missing []map[string]any
	for _, member := range clan.Members {
		if !clanMemberEligible(member, roles, townHalls) {
			continue
		}
		raidMember, ok := raidMembers[member.Tag]
		attackLimit := 5
		attacks := 0
		if ok {
			attackLimit = raidMember.AttackLimit + raidMember.BonusAttackLimit
			attacks = raidMember.AttackCount
		}
		if attacks >= attackLimit-threshold {
			continue
		}
		missing = append(missing, map[string]any{
			"name":          member.Name,
			"tag":           member.Tag,
			"townhall":      member.TownHall,
			"role":          member.Role,
			"attacks":       attacks,
			"total_attacks": attackLimit,
		})
	}
	return missing
}

func clanMemberEligible(member clashy.ClanMember, roles []string, townHalls []int) bool {
	if len(roles) > 0 && !stringContains(roles, string(member.Role)) {
		return false
	}
	if len(townHalls) > 0 && !intContains(townHalls, member.TownHall) {
		return false
	}
	return true
}

type botCWLState struct {
	Season            string          `json:"season,omitempty"`
	GroupState        string          `json:"group_state,omitempty"`
	GroupHash         uint64          `json:"group_hash,omitempty"`
	GroupRaw          json.RawMessage `json:"group_raw,omitempty"`
	GroupCheckedAt    time.Time       `json:"group_checked_at,omitempty"`
	BattleWarTag      string          `json:"battle_war_tag,omitempty"`
	PreparationWarTag string          `json:"preparation_war_tag,omitempty"`
	Ended             bool            `json:"ended,omitempty"`
	NoSpin            bool            `json:"no_spin,omitempty"`
}

type cwlWarFetchResult struct {
	war *clashy.ClanWar
	raw []byte
	err error
}

type cwlWarFetchCall struct {
	done   chan struct{}
	result cwlWarFetchResult
}

// A CWL matchup can contain two tracked clans. This cycle-local cache makes
// those clans share the same tagged-war request without introducing durable or
// cross-process coordination.
type cwlCycleWarCache struct {
	mu    sync.Mutex
	calls map[string]*cwlWarFetchCall
}

func newCWLCycleWarCache() *cwlCycleWarCache {
	return &cwlCycleWarCache{calls: make(map[string]*cwlWarFetchCall)}
}

func (c *cwlCycleWarCache) fetch(ctx context.Context, warTag string, fetch func(context.Context) (*clashy.ClanWar, []byte, error)) (*clashy.ClanWar, []byte, error) {
	c.mu.Lock()
	if call, ok := c.calls[warTag]; ok {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-call.done:
			return call.result.war, call.result.raw, call.result.err
		}
	}
	call := &cwlWarFetchCall{done: make(chan struct{})}
	c.calls[warTag] = call
	c.mu.Unlock()

	call.result.war, call.result.raw, call.result.err = fetch(ctx)
	close(call.done)
	return call.result.war, call.result.raw, call.result.err
}

func (d *trackedClansDomain) runCWLLoop(ctx context.Context, app *platform.App, limiter *clashy.Limiter) error {
	for {
		start := time.Now()
		err := d.runCWLCycle(ctx, app, limiter)
		app.Stats.RecordProcess(trackedClansDomainName, time.Since(start))
		if err != nil {
			return err
		}
		// Live CWL shares the same limiter as regular-war and clan polling.
		// CWLSyncSeconds belongs to the bulk history worker, not live feeds.
		// Avoid a CPU spin when every target is a known nonparticipant.
		d.activeCWLMu.RLock()
		hasActive := len(d.activeCWL) > 0
		d.activeCWLMu.RUnlock()
		if !hasActive {
			if err := sleepOrDone(ctx, time.Second); err != nil {
				return err
			}
		}
	}
}

func (d *trackedClansDomain) runCWLCycle(ctx context.Context, app *platform.App, limiter *clashy.Limiter) error {
	tags := d.targetTags("wars")
	now := time.Now().UTC()
	cache := newCWLCycleWarCache()
	return runBounded(ctx, platform.RequestConcurrency(app.Config.TrackedClanRequestsPerSecond), tags, func(workerCtx context.Context, tag string) error {
		if err := d.processCWLTarget(workerCtx, app, limiter, cache, tag, now); err != nil {
			if workerCtx.Err() != nil {
				return workerCtx.Err()
			}
			// One clan's private/broken CWL response must not stop live tracking
			// for every other clan. The next cycle retries it naturally.
			app.Logger.Error("live CWL tracking failed", "tag", tag, "err", err)
			app.Stats.SetReady(trackedClansDomainName, false, err.Error())
		}
		return nil
	})
}

func (d *trackedClansDomain) processCWLTarget(ctx context.Context, app *platform.App, limiter *clashy.Limiter, cache *cwlCycleWarCache, tag string, now time.Time) error {
	state, _, ok, err := loadTrackedClanSnapshot[botCWLState](ctx, d.snapshots, d.snapshotPrefix, d.cwlStateSnapshot, tag)
	if err != nil {
		return err
	}
	season := utils.CurrentSeason(now)
	if ok && poisonedPreviousSeasonCWLState(*state, season) {
		// Earlier releases stamped the current season onto a previous season's
		// ended league group without clearing Ended or GroupState. Drop that
		// poisoned snapshot so affected clans rediscover this month's CWL.
		ok = false
		state = nil
	}
	if ok {
		state.Season = cwlSeasonMonth(state.Season)
		d.setCWLActive(tag, state.Season == season && !state.Ended && !state.NoSpin && (state.BattleWarTag != "" || state.PreparationWarTag != "" || state.GroupState == "preparation" || state.GroupState == "inWar"))
	}
	if ok && !shouldPollCWL(now, *state) {
		d.setCWLActive(tag, false)
		return nil
	}

	// A cold start or new target must discover this month's CWL even after
	// signup closes. Carrying last month's terminal state would suppress it.
	currentSeason := ok && state.Season == season
	current := botCWLState{Season: season}
	if currentSeason {
		current = *state
	}
	refreshGroup := shouldRefreshCWLGroup(now, current, currentSeason)

	if current.BattleWarTag != "" {
		war, raw, err := d.fetchCachedCWLWar(ctx, app, limiter, cache, current.BattleWarTag)
		if err != nil {
			return err
		}
		if war != nil {
			if err := d.handleCWLWarChange(ctx, app, tag, current.BattleWarTag, *war, raw, current.GroupRaw, cwlWarBattle, false, true); err != nil {
				return err
			}
			if war.State == clashy.WarStateEnded {
				current.BattleWarTag = ""
				refreshGroup = true
			}
		}
	}
	if current.PreparationWarTag != "" {
		warTag := current.PreparationWarTag
		war, raw, err := d.fetchCachedCWLWar(ctx, app, limiter, cache, warTag)
		if err != nil {
			return err
		}
		if war != nil {
			if war.State == clashy.WarStateInWar {
				becameBattle := current.BattleWarTag != warTag
				current.BattleWarTag = warTag
				current.PreparationWarTag = ""
				if err := d.handleCWLWarChange(ctx, app, tag, warTag, *war, raw, current.GroupRaw, cwlWarBattle, becameBattle, true); err != nil {
					return err
				}
				refreshGroup = true
			} else if war.State == clashy.WarStateEnded {
				current.PreparationWarTag = ""
				refreshGroup = true
			} else if err := d.handleCWLWarChange(ctx, app, tag, warTag, *war, raw, current.GroupRaw, cwlWarPreparation, false, current.BattleWarTag == "" && isFirstCWLRoundRaw(current.GroupRaw)); err != nil {
				return err
			}
		}
	}
	if !refreshGroup {
		return storeTrackedClanValue(ctx, d.snapshots, d.snapshotPrefix, d.cwlStateSnapshot, tag, current)
	}

	group, raw, err := d.fetchCWLGroup(ctx, app, limiter, tag)
	if err != nil {
		return err
	}
	if group == nil || groupNotInThisSeason(group, now) {
		// Remember that this clan was checked this season without carrying a
		// prior season's terminal "ended" state, raw group payload, or stale
		// war tags into the current month. During signup it keeps polling;
		// once signup closes, NoSpin stops further lookups for the month.
		notActive := botCWLState{
			Season:         season,
			GroupState:     "notInWar",
			GroupCheckedAt: now,
			NoSpin:         cwlSignupClosed(now),
		}
		d.setCWLActive(tag, false)
		return storeTrackedClanValue(ctx, d.snapshots, d.snapshotPrefix, d.cwlStateSnapshot, tag, notActive)
	}
	currentState := cwlStateFromGroup(group, raw, now)
	currentState.GroupCheckedAt = now
	currentState.GroupRaw = append(json.RawMessage(nil), raw...)
	if currentState.Ended {
		d.setCWLActive(tag, false)
		return storeTrackedClanValue(ctx, d.snapshots, d.snapshotPrefix, d.cwlStateSnapshot, tag, currentState)
	}
	resolved, err := d.resolveClanCWLWars(ctx, app, limiter, cache, tag, group)
	if err != nil {
		return err
	}
	previousBattleTag := current.BattleWarTag
	previousPreparationTag := current.PreparationWarTag
	currentState.BattleWarTag = resolved.battleTag
	currentState.PreparationWarTag = resolved.preparationTag
	// Publish the newly discovered panel even on a cold start. Its snapshot
	// seeds comparisons, so only attacks observed afterward enter the feed.
	if resolved.battle != nil {
		announce := previousBattleTag != resolved.battleTag
		if err := d.handleCWLWarChange(ctx, app, tag, resolved.battleTag, *resolved.battle.war, resolved.battle.raw, currentState.GroupRaw, cwlWarBattle, announce, true); err != nil {
			return err
		}
	}
	if resolved.preparation != nil && resolved.preparationTag != resolved.battleTag {
		announce := previousPreparationTag != resolved.preparationTag
		// Only Round 1 preparation owns the war panel before battle starts.
		// From Round 2 onward, a preparation war belongs to tomorrow's round and
		// must never hijack or prematurely create the war panel during rollover.
		panelTarget := resolved.battle == nil && resolved.roundCount <= 1
		if err := d.handleCWLWarChange(ctx, app, tag, resolved.preparationTag, *resolved.preparation.war, resolved.preparation.raw, currentState.GroupRaw, cwlWarPreparation, announce, panelTarget); err != nil {
			return err
		}
	}
	d.setCWLActive(tag, true)
	return storeTrackedClanValue(ctx, d.snapshots, d.snapshotPrefix, d.cwlStateSnapshot, tag, currentState)
}

func shouldRefreshCWLGroup(now time.Time, state botCWLState, hasState bool) bool {
	if !hasState || state.GroupCheckedAt.IsZero() || now.Sub(state.GroupCheckedAt) >= cwlGroupRefreshPeriod {
		return true
	}
	waitingForWarTags := state.GroupState == "preparation" || state.GroupState == "inWar"
	return waitingForWarTags && state.BattleWarTag == "" && state.PreparationWarTag == ""
}

func (d *trackedClansDomain) fetchCachedCWLWar(ctx context.Context, app *platform.App, limiter *clashy.Limiter, cache *cwlCycleWarCache, warTag string) (*clashy.ClanWar, []byte, error) {
	return cache.fetch(ctx, warTag, func(fetchCtx context.Context) (*clashy.ClanWar, []byte, error) {
		return d.fetchCWLWar(fetchCtx, app, limiter, warTag)
	})
}

type resolvedClanCWLWars struct {
	battleTag      string
	preparationTag string
	battle         *cwlWarFetchResult
	preparation    *cwlWarFetchResult
	roundCount     int
}

func (d *trackedClansDomain) resolveClanCWLWars(ctx context.Context, app *platform.App, limiter *clashy.Limiter, cache *cwlCycleWarCache, clanTag string, group *clashy.ClanWarLeagueGroup) (resolvedClanCWLWars, error) {
	var out resolvedClanCWLWars
	if group == nil || group.State == "ended" {
		return out, nil
	}
	rounds := validCWLWarTagRounds(group)
	out.roundCount = len(rounds)
	if len(rounds) == 0 {
		return out, nil
	}
	latestTag, latest, err := d.findClanCWLWarCached(ctx, app, limiter, cache, clanTag, rounds[len(rounds)-1])
	if err != nil {
		return out, err
	}
	if latest != nil {
		// War states can differ within a round while battle starts. Use the
		// tracked clan's war so a group refresh cannot demote its active battle.
		switch latest.war.State {
		case clashy.WarStateInWar:
			out.battleTag, out.battle = latestTag, latest
			return out, nil
		case clashy.WarStatePreparation:
			out.preparationTag, out.preparation = latestTag, latest
		case clashy.WarStateEnded:
			return out, nil
		}
	}

	// The previous round can still be in battle while the latest prepares.
	// Around round rollover Supercell's cached war response for the previous
	// round can also lag in preparation after the next round's tags appear.
	// Keep polling that previous round so battle start is detected immediately
	// instead of jumping ahead to tomorrow's preparation round for 15 minutes.
	if len(rounds) > 1 {
		battleTag, battle, err := d.findClanCWLWarCached(ctx, app, limiter, cache, clanTag, rounds[len(rounds)-2])
		if err != nil {
			return out, err
		}
		if battle != nil {
			switch battle.war.State {
			case clashy.WarStateInWar:
				out.battleTag, out.battle = battleTag, battle
			case clashy.WarStatePreparation:
				out.preparationTag, out.preparation = battleTag, battle
			}
		}
	}
	return out, nil
}

func isFirstCWLRoundRaw(groupRaw json.RawMessage) bool {
	if len(groupRaw) == 0 {
		return false
	}
	var group clashy.ClanWarLeagueGroup
	if err := json.Unmarshal(groupRaw, &group); err != nil {
		return false
	}
	return len(validCWLWarTagRounds(&group)) <= 1
}

func validCWLWarTagRounds(group *clashy.ClanWarLeagueGroup) [][]string {
	if group == nil {
		return nil
	}
	out := make([][]string, 0, len(group.Rounds))
	for _, round := range group.Rounds {
		tags := make([]string, 0, len(round.WarTags))
		for _, tag := range round.WarTags {
			if tag != "" && tag != "#0" {
				tags = append(tags, tag)
			}
		}
		if len(tags) > 0 {
			out = append(out, tags)
		}
	}
	return out
}

func (d *trackedClansDomain) findClanCWLWarCached(ctx context.Context, app *platform.App, limiter *clashy.Limiter, cache *cwlCycleWarCache, clanTag string, warTags []string) (string, *cwlWarFetchResult, error) {
	for _, warTag := range warTags {
		war, raw, err := d.fetchCachedCWLWar(ctx, app, limiter, cache, warTag)
		if err != nil {
			return "", nil, err
		}
		if war != nil && warContainsClan(*war, clanTag) {
			return warTag, &cwlWarFetchResult{war: war, raw: raw}, nil
		}
	}
	return "", nil, nil
}

func (d *trackedClansDomain) fetchCWLGroup(ctx context.Context, app *platform.App, limiter *clashy.Limiter, tag string) (*clashy.ClanWarLeagueGroup, []byte, error) {
	group, err := retryLimitedClashFetch(ctx, app, limiter, func(fetchCtx context.Context) (*clashy.ClanWarLeagueGroup, error) {
		start := time.Now()
		group, err := app.Clash.GetLeagueGroup(fetchCtx, tag)
		app.Stats.RecordRequest(trackedClansDomainName, time.Since(start), err)
		return group, err
	})
	if err != nil {
		var notFound *clashy.NotFound
		if errors.As(err, &notFound) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	return group, jsonBytes(group), nil
}

func (d *trackedClansDomain) fetchCWLWar(ctx context.Context, app *platform.App, limiter *clashy.Limiter, warTag string) (*clashy.ClanWar, []byte, error) {
	wars, err := retryLimitedClashFetch(ctx, app, limiter, func(fetchCtx context.Context) ([]clashy.ClanWar, error) {
		start := time.Now()
		wars, err := app.Clash.GetLeagueWars(fetchCtx, []string{warTag})
		app.Stats.RecordRequest(trackedClansDomainName, time.Since(start), err)
		return wars, err
	})
	if err != nil {
		var notFound *clashy.NotFound
		if errors.As(err, &notFound) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	if len(wars) == 0 {
		return nil, nil, nil
	}
	return &wars[0], jsonBytes(wars[0]), nil
}

type cwlWarRole string

const (
	cwlWarBattle      cwlWarRole = "battle"
	cwlWarPreparation cwlWarRole = "preparation"
)

func (d *trackedClansDomain) handleCWLWarChange(
	ctx context.Context,
	app *platform.App,
	clanTag string,
	warTag string,
	war clashy.ClanWar,
	raw []byte,
	groupRaw json.RawMessage,
	role cwlWarRole,
	announce bool,
	panelTarget bool,
) error {
	// Current battle and next preparation overlap during CWL, so each war tag
	// owns an independent comparison snapshot.
	snapshotKind := "cwlwar:" + strings.TrimPrefix(warTag, "#")
	previous, raw, hasPrevious, changed, err := loadTrackedClanSnapshotChange(ctx, d.snapshots, d.snapshotPrefix, snapshotKind, clanTag, war, raw)
	if err != nil {
		return err
	}
	newIdentity := !hasPrevious || previous == nil || !sameWarIdentity(*previous, war)
	// The group checkpoint is saved after the war snapshot. A failed refresh
	// or restart can replay a role change whose war phase already committed.
	announce = announce && (newIdentity || previous.State != war.State)
	if !changed && !announce {
		return nil
	}
	if newIdentity {
		scheduleKey, err := d.store.UpsertCurrentWar(ctx, clanTag, war, warTag)
		if err != nil {
			return err
		}
		if scheduleKey != "" {
			if err := app.PublishEvent(ctx, platform.Event{Topic: "war_schedule", ClanTag: clanTag, Value: map[string]any{
				"type": "war_available", "schedule_key": scheduleKey,
			}}); err != nil {
				return err
			}
		}
	}

	if d.publishesWarEvents(clanTag) {
		app.Stats.SetReady(trackedClansDomainName, true, "")
		warPayload := json.RawMessage(raw)
		groupPayload := json.RawMessage(groupRaw)
		base := cwlWarEventBase(clanTag, warTag, war, warPayload, groupPayload, role, panelTarget)
		if announce {
			base["type"] = "new_war"
			if err := app.PublishEvent(ctx, platform.Event{Topic: "war", ClanTag: clanTag, Value: base}); err != nil {
				return err
			}
		}
		if role == cwlWarPreparation && !announce && hasPrevious && previous != nil {
			if lineup := cwlLineupChanges(*previous, war); cwlLineupChanged(lineup) {
				for key, value := range base {
					lineup[key] = value
				}
				if err := app.PublishEvent(ctx, platform.Event{Topic: "war", ClanTag: clanTag, Value: lineup}); err != nil {
					return err
				}
			}
		} else if role == cwlWarBattle && hasPrevious && previous != nil && sameWarIdentity(*previous, war) {
			// A known preparation snapshot is a valid attack baseline even when
			// this poll also announces battle start. Saving without this diff
			// would permanently swallow every hit in the first battle response.
			if attacks := newWarAttacks(*previous, war); len(attacks) > 0 {
				attackEvent := cloneAnyMap(base)
				attackEvent["type"] = "new_attacks"
				attackEvent["attacks"] = attacks
				if err := app.PublishEvent(ctx, platform.Event{Topic: "war", ClanTag: clanTag, Value: attackEvent}); err != nil {
					return err
				}
			}
			if !announce && previous.State != war.State {
				stateEvent := cloneAnyMap(base)
				stateEvent["type"] = "war_state"
				stateEvent["previous_war"] = json.RawMessage(jsonBytes(previous))
				if err := app.PublishEvent(ctx, platform.Event{Topic: "war", ClanTag: clanTag, Value: stateEvent}); err != nil {
					return err
				}
			}
		}
	}
	if changed {
		return d.snapshots.StoreRaw(ctx, trackedClanSnapshotKey(d.snapshotPrefix, snapshotKind, clanTag), raw)
	}
	return nil
}

func cwlWarEventBase(clanTag, warTag string, war clashy.ClanWar, warPayload, groupPayload json.RawMessage, role cwlWarRole, panelTarget bool) map[string]any {
	return map[string]any{
		"clan_tag": clanTag, "opponent_tag": warOpponentTag(war, clanTag),
		"war_type": "cwl", "war_role": string(role), "war_tag": warTag,
		"panel_target": panelTarget, "war": warPayload, "league_group": groupPayload,
	}
}

func cloneAnyMap(source map[string]any) map[string]any {
	clone := make(map[string]any, len(source)+2)
	for key, value := range source {
		clone[key] = value
	}
	return clone
}

func warOpponentTag(war clashy.ClanWar, clanTag string) string {
	if war.Clan != nil && war.Clan.Tag != clanTag {
		return war.Clan.Tag
	}
	if war.Opponent != nil && war.Opponent.Tag != clanTag {
		return war.Opponent.Tag
	}
	return ""
}

func storeTrackedClanValue(ctx context.Context, store trackedClanSnapshotStore, prefix, kind, tag string, value any) error {
	return store.StoreRaw(ctx, trackedClanSnapshotKey(prefix, kind, tag), jsonBytes(value))
}

func shouldPollCWL(now time.Time, state botCWLState) bool {
	season := utils.CurrentSeason(now)
	state.Season = cwlSeasonMonth(state.Season)
	if poisonedPreviousSeasonCWLState(state, season) {
		return true
	}
	if state.Season == season && (state.Ended || state.NoSpin) {
		return false
	}
	// The signup window limits repeated negative lookups, not discovery after
	// a restart, cache loss, newly configured clan, or month rollover. A miss
	// after signup is stored as NoSpin and still stops subsequent polling.
	if state.Season != season || cwlDiscoveryWindow(now) {
		return true
	}
	return state.Season == season && state.GroupState != "" && state.GroupState != "ended"
}

// poisonedPreviousSeasonCWLState detects snapshots written before the month
// rollover fix, where Season was overwritten to the current month while
// GroupRaw still held the prior month's ended group.
func poisonedPreviousSeasonCWLState(state botCWLState, season string) bool {
	if cwlSeasonMonth(state.Season) != season || len(state.GroupRaw) == 0 {
		return false
	}
	var group struct {
		Season string `json:"season"`
	}
	if err := json.Unmarshal(state.GroupRaw, &group); err != nil {
		return false
	}
	return group.Season != "" && cwlSeasonMonth(group.Season) != season
}

func cwlDiscoveryWindow(now time.Time) bool {
	day := now.UTC().Day()
	return day >= 1 && day <= 3
}

func cwlSignupClosed(now time.Time) bool {
	return now.UTC().Day() > 3
}

func cwlStateFromGroup(group *clashy.ClanWarLeagueGroup, raw []byte, now time.Time) botCWLState {
	state := botCWLState{Season: utils.CurrentSeason(now)}
	if group == nil {
		return state
	}
	if group.Season != "" {
		state.Season = cwlSeasonMonth(group.Season)
	}
	state.GroupState = group.State
	state.GroupHash = hashBytes(raw)
	state.Ended = group.State == "ended"
	return state
}

func groupNotInThisSeason(group *clashy.ClanWarLeagueGroup, now time.Time) bool {
	if group == nil {
		return true
	}
	if group.State == "notInWar" || group.State == "groupNotFound" {
		return true
	}
	return group.Season != "" && cwlSeasonMonth(group.Season) != utils.CurrentSeason(now)
}

func warContainsClan(war clashy.ClanWar, clanTag string) bool {
	if war.Clan != nil && war.Clan.Tag == clanTag {
		return true
	}
	return war.Opponent != nil && war.Opponent.Tag == clanTag
}

func cwlLineupChanges(previous, current clashy.ClanWar) map[string]any {
	changes := map[string]any{
		"type":             "cwl_lineup_change",
		"clan_tag":         "",
		"war":              json.RawMessage(jsonBytes(current)),
		"added":            []clashy.ClanWarMember{},
		"removed":          []clashy.ClanWarMember{},
		"opponent_added":   []clashy.ClanWarMember{},
		"opponent_removed": []clashy.ClanWarMember{},
	}
	if current.Clan != nil {
		changes["clan_tag"] = current.Clan.Tag
	}
	if previous.Clan != nil && current.Clan != nil {
		added, removed := warMemberDiff(previous.Clan.Members, current.Clan.Members)
		changes["added"] = added
		changes["removed"] = removed
	}
	if previous.Opponent != nil && current.Opponent != nil {
		added, removed := warMemberDiff(previous.Opponent.Members, current.Opponent.Members)
		changes["opponent_added"] = added
		changes["opponent_removed"] = removed
	}
	return changes
}

func cwlLineupChanged(value map[string]any) bool {
	for _, key := range []string{"added", "removed", "opponent_added", "opponent_removed"} {
		if members, _ := value[key].([]clashy.ClanWarMember); len(members) > 0 {
			return true
		}
	}
	return false
}

func warMemberDiff(previous, current []clashy.ClanWarMember) ([]clashy.ClanWarMember, []clashy.ClanWarMember) {
	previousByTag := make(map[string]clashy.ClanWarMember)
	currentByTag := make(map[string]clashy.ClanWarMember)
	for _, member := range previous {
		previousByTag[member.Tag] = member
	}
	for _, member := range current {
		currentByTag[member.Tag] = member
	}
	var added []clashy.ClanWarMember
	for _, member := range current {
		if _, ok := previousByTag[member.Tag]; !ok {
			added = append(added, member)
		}
	}
	var removed []clashy.ClanWarMember
	for _, member := range previous {
		if _, ok := currentByTag[member.Tag]; !ok {
			removed = append(removed, member)
		}
	}
	return added, removed
}

func hashBytes(raw []byte) uint64 {
	var hash uint64 = 1469598103934665603
	for _, value := range raw {
		hash ^= uint64(value)
		hash *= 1099511628211
	}
	return hash
}

func stringContains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func intContains(values []int, target int) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func jsonBytes(value any) []byte {
	raw, _ := json.Marshal(value)
	return raw
}
