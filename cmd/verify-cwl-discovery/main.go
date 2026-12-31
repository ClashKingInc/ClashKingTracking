// Drive the real tracked-clan and Discord delivery services against disposable
// SQL/Valkey and loopback providers. No production requests or messages occur.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"clashking_tracking/internal/platform"
	"clashking_tracking/internal/utils"
	"clashking_tracking/scripts"
	clashy "github.com/clashkinginc/clashy.go"
	"github.com/jackc/pgx/v5/pgxpool"
	valkey "github.com/valkey-io/valkey-go"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func check(ok bool, msg string) {
	if !ok {
		panic(msg)
	}
}
func wait(ctx context.Context, msg string, f func() bool) {
	for !f() {
		select {
		case <-ctx.Done():
			panic("timeout: " + msg)
		case <-time.After(25 * time.Millisecond):
		}
	}
}
func main() {
	dsn, addr := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_VALKEY_ADDR")
	check(os.Getenv("CLASHKING_DISPOSABLE_TIMESCALE") == "1" && os.Getenv("CLASHKING_DISPOSABLE_VALKEY") == "1" && strings.Contains(dsn, "@127.0.0.1:") && strings.HasPrefix(addr, "127.0.0.1:"), "disposable loopback services required")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	db, e := pgxpool.New(ctx, dsn)
	must(e)
	defer db.Close()
	cache, e := valkey.NewClient(valkey.ClientOption{InitAddress: []string{addr}})
	must(e)
	defer cache.Close()
	const guild = "999999999999992901"
	const appID = "999999999999992902"
	const hook = "999999999999992903"
	const channel = "999999999999992904"
	var attack, preparation, transitionScenario, mixedRound, previousSeasonEndedGroup, rolloverLagScenario, rolloverBattleReady atomic.Bool
	var earlyFeeds atomic.Int32
	var failClan atomic.Bool
	var panels, feeds, groups, battleStarts atomic.Int32
	now := time.Now().UTC()
	// Anchor on the first of the month before subtracting one month so day-31
	// runs (e.g. Dec 31 -> Nov 31 -> Dec 1) never normalize back into the current season.
	previousSeason := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC).AddDate(0, -1, 0).Format("2006-01")
	stamp := func(t time.Time) string { return t.Format("20060102T150405.000Z") }
	war := func() map[string]any {
		old := map[string]any{"tag": "#PYC", "name": "Already Hit", "townhallLevel": 16, "mapPosition": 2, "attacks": []any{map[string]any{"attackerTag": "#PYC", "defenderTag": "#PYG", "stars": 2, "destructionPercentage": 80, "order": 1, "duration": 90}}}
		newMember := map[string]any{"tag": "#PYP", "name": "Attacker", "townhallLevel": 16, "mapPosition": 1}
		own := map[string]any{"tag": "#PYL", "name": "Active CWL", "clanLevel": 10, "badgeUrls": map[string]string{}, "attacks": 1, "stars": 2, "destructionPercentage": 40, "members": []any{old, newMember}}
		if attack.Load() {
			newMember["attacks"] = []any{map[string]any{"attackerTag": "#PYP", "defenderTag": "#PYG", "stars": 3, "destructionPercentage": 100, "order": 2, "duration": 90}}
			own["attacks"] = 2
			own["stars"] = 3
			own["destructionPercentage"] = 50
		}
		state, warTag := "inWar", "#CWLP"
		prepTime, startTime, endTime := now.Add(-25*time.Hour), now.Add(-time.Hour), now.Add(23*time.Hour)
		if transitionScenario.Load() {
			warTag = "#CWLQ"
			prepTime, startTime, endTime = now.Add(-24*time.Hour), now, now.Add(24*time.Hour)
			old["name"] = "Early Hit"
			if preparation.Load() {
				state = "preparation"
				delete(old, "attacks")
				own["attacks"] = 0
			}
		}
		return map[string]any{"tag": warTag, "state": state, "teamSize": 2, "attacksPerMember": 1, "preparationStartTime": stamp(prepTime), "startTime": stamp(startTime), "endTime": stamp(endTime), "clan": own, "opponent": map[string]any{"tag": "#PYQ", "name": "Opponent", "clanLevel": 10, "badgeUrls": map[string]string{}, "attacks": 0, "stars": 0, "destructionPercentage": 0, "members": []any{map[string]any{"tag": "#PYG", "name": "Defender", "townhallLevel": 16, "mapPosition": 1}}}}
	}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/emojis"):
			fmt.Fprint(w, `{"items":[{"id":"999999999999992991","name":"refresh"}]}`)
		case strings.HasSuffix(r.URL.Path, "/webhooks/"+hook):
			json.NewEncoder(w).Encode(map[string]any{"id": hook, "type": 1, "guild_id": guild, "channel_id": channel, "application_id": appID, "token": "fixture"})
		case strings.Contains(r.URL.Path, "/webhooks/"+hook+"/fixture"):
			var body struct {
				Content string `json:"content"`
				Embeds  []struct {
					Fields []struct {
						Name string `json:"name"`
					} `json:"fields"`
				} `json:"embeds"`
				Components []struct {
					Components []struct {
						Label    string `json:"label"`
						CustomID string `json:"custom_id"`
						Emoji    *struct {
							ID   string `json:"id"`
							Name string `json:"name"`
						} `json:"emoji"`
					} `json:"components"`
				} `json:"components"`
			}
			must(json.NewDecoder(r.Body).Decode(&body))
			for _, row := range body.Components {
				for _, button := range row.Components {
					if strings.HasPrefix(button.CustomID, "ck:war:refresh:") {
						check(button.Label == "", "war panel refresh button must be icon-only")
						check(button.Emoji != nil && button.Emoji.ID == "999999999999992991" && button.Emoji.Name == "refresh", "war panel refresh button missing refresh emoji")
					}
				}
			}
			for _, embed := range body.Embeds {
				for _, field := range embed.Fields {
					if field.Name == "War Started Against" {
						battleStarts.Add(1)
					}
				}
			}
			if content := body.Content; strings.Contains(content, "Already Hit") {
				panic("replayed a historical attack")
			} else if strings.Contains(content, "Early Hit") {
				earlyFeeds.Add(1)
			} else if strings.Contains(content, "Attacker") {
				feeds.Add(1)
			} else if len(body.Embeds) > 0 {
				panels.Add(1)
			}
			json.NewEncoder(w).Encode(map[string]any{"id": "999999999999992905", "channel_id": channel, "type": 0})
		case strings.HasSuffix(r.URL.Path, "/currentwar/leaguegroup"):
			groups.Add(1)
			if previousSeasonEndedGroup.Load() {
				json.NewEncoder(w).Encode(map[string]any{"season": previousSeason, "state": "ended", "clans": []any{}, "rounds": []any{}})
				return
			}
			if rolloverLagScenario.Load() {
				json.NewEncoder(w).Encode(map[string]any{"season": now.Format("2006-01"), "state": "inWar", "clans": []any{}, "rounds": []any{map[string]any{"warTags": []string{"#CWLR1"}}, map[string]any{"warTags": []string{"#CWLR2"}}}})
				return
			}
			tag := "#CWLP"
			if transitionScenario.Load() {
				tag = "#CWLQ"
			}
			tags := []string{tag}
			if mixedRound.Load() {
				tags = []string{"#CWLJ", tag}
			}
			json.NewEncoder(w).Encode(map[string]any{"season": now.Format("2006-01"), "state": "inWar", "clans": []any{}, "rounds": []any{map[string]any{"warTags": tags}}})
		case strings.Contains(r.URL.Path, "/clanwarleagues/wars/"):
			current := war()
			if strings.HasSuffix(r.URL.Path, "#CWLJ") {
				current["state"] = "preparation"
				current["clan"] = map[string]any{"tag": "#PYJ"}
			} else if strings.HasSuffix(r.URL.Path, "#CWLR1") {
				current["tag"] = "#CWLR1"
				current["preparationStartTime"] = stamp(now.Add(-24 * time.Hour))
				current["startTime"] = stamp(now.Add(-time.Minute))
				current["endTime"] = stamp(now.Add(23 * time.Hour))
				current["opponent"] = map[string]any{"tag": "#PYR1", "name": "Round 1 Opponent", "clanLevel": 10, "badgeUrls": map[string]string{}, "attacks": 0, "stars": 0, "destructionPercentage": 0, "members": []any{map[string]any{"tag": "#PYG", "name": "Defender", "townhallLevel": 16, "mapPosition": 1}}}
				if rolloverBattleReady.Load() {
					current["state"] = "inWar"
				} else {
					current["state"] = "preparation"
				}
			} else if strings.HasSuffix(r.URL.Path, "#CWLR2") {
				current["tag"] = "#CWLR2"
				current["state"] = "preparation"
				current["preparationStartTime"] = stamp(now)
				current["startTime"] = stamp(now.Add(24 * time.Hour))
				current["endTime"] = stamp(now.Add(48 * time.Hour))
				current["opponent"] = map[string]any{"tag": "#PYR2", "name": "Round 2 Opponent", "clanLevel": 10, "badgeUrls": map[string]string{}, "attacks": 0, "stars": 0, "destructionPercentage": 0, "members": []any{map[string]any{"tag": "#PYG", "name": "Defender", "townhallLevel": 16, "mapPosition": 1}}}
			}
			json.NewEncoder(w).Encode(current)
		case strings.HasSuffix(r.URL.Path, "/currentwar"):
			fmt.Fprint(w, `{"state":"notInWar"}`)
		case strings.Contains(r.URL.Path, "/clans/"):
			if failClan.Load() {
				// A 5xx closes the shared maintenance gate; this fixture has no
				// maintenance controller. Use a real non-outage error to isolate
				// clan health recovery without blocking later CWL discovery.
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `{"reason":"gatewayTimeout"}`)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"tag": "#PYL", "name": "Active CWL", "clanLevel": 10, "members": 1, "memberList": []any{}, "badgeUrls": map[string]string{}})
		default:
			http.Error(w, "unexpected route "+r.URL.Path, 404)
		}
	}))
	defer provider.Close()
	_, e = db.Exec(ctx, `INSERT INTO servers(id,name,last_command_at) VALUES($1,'CWL discovery fixture',now());
 `, guild)
	must(e)
	_, e = db.Exec(ctx, `INSERT INTO basic_clan(tag,name,public_war_log,war_wins,member_count,badge_token,troops_donated,troops_received) VALUES('#PYL','CWL fixture',true,0,1,'',0,0)`)
	must(e)
	_, e = db.Exec(ctx, `INSERT INTO server_clans(server_id,tag) VALUES($1,'#PYL')`, guild)
	must(e)
	_, e = db.Exec(ctx, `INSERT INTO server_logs(server_id,clan_tag,type,webhook_id) VALUES($1,'#PYL','war_panel',$2),($1,'#PYL','war_log',$2)`, guild, hook)
	must(e)
	cfg := clashy.DefaultClientConfig()
	cfg.BaseURL = provider.URL + "/v1"
	cfg.LookupCache = false
	cfg.UpdateCache = false
	client, e := clashy.NewClient(cfg)
	must(e)
	defer client.Close()
	app := &platform.App{Config: platform.Config{TimescaleURL: dsn, ValkeyAddr: addr, TrackedClanRequestsPerSecond: 50, TrackedClanTargetRefreshSeconds: 1, TrackedClanSnapshotPrefix: "cwl-discovery:", TrackedClanCWLStateSnapshot: "cwlstate", CWLSyncSeconds: 1800, EventStreamName: "cwl-discovery-events", EventStreamRetentionSeconds: 300, EventStreamReclaimIdleSeconds: 1, DiscordBotToken: base64.RawStdEncoding.EncodeToString([]byte(appID)) + ".local.local", DiscordAPIURL: provider.URL, ClashKingAPIURL: provider.URL, ClashKingAPIToken: "fixture", DiscordDeliveryBatchSize: 20}, Clash: client, Valkey: cache, Logger: slog.New(slog.NewTextHandler(os.Stderr, nil)), Stats: platform.NewTracker(), Availability: platform.NewAvailabilityGate(nil)}
	deliveryCtx, stopDelivery := context.WithCancel(ctx)
	defer stopDelivery()
	deliveryDone := make(chan error, 1)
	go func() {
		err := scripts.NewDiscordDeliveryDomain().Run(deliveryCtx, app)
		if deliveryCtx.Err() == nil {
			panic(fmt.Sprintf("delivery exited early: %v", err))
		}
		deliveryDone <- err
	}()
	run := func() context.CancelFunc {
		runCtx, stop := context.WithCancel(ctx)
		runApp := *app
		runApp.Availability = platform.NewAvailabilityGate(nil)
		done := make(chan error, 1)
		go func() {
			err := scripts.NewTrackedClansDomain().Run(runCtx, &runApp)
			if runCtx.Err() == nil {
				panic(fmt.Sprintf("tracking exited early: %v", err))
			}
			done <- err
		}()
		return func() {
			stop()
			select {
			case <-done:
			case <-ctx.Done():
				panic("tracker did not stop")
			}
		}
	}
	stop := run()
	wait(ctx, "cold-start CWL panel", func() bool { return panels.Load() > 0 })
	check(feeds.Load() == 0, "cold start replayed old attacks")
	clanHealth := func() (bool, int64) {
		for _, domain := range app.Stats.Snapshot().Domains {
			if domain.Name == "trackedclans.clans" {
				return domain.Healthy, domain.Requests
			}
		}
		return true, 0
	}
	failClan.Store(true)
	wait(ctx, "tracked clan upstream error", func() bool { healthy, _ := clanHealth(); return !healthy })
	_, failedRequests := clanHealth()
	failClan.Store(false)
	wait(ctx, "unchanged tracked clan recovers health", func() bool { healthy, requests := clanHealth(); return healthy && requests > failedRequests })
	fmt.Println("PASS tracked-clan health recovers after upstream 403 and unchanged successful snapshot")
	attack.Store(true)
	wait(ctx, "new CWL attack delivered", func() bool { return feeds.Load() > 0 })
	stop()
	check(groups.Load() == 1, "unchanged active group repeatedly rediscovered")
	fmt.Println("PASS cold-start CWL discovery, initial panel and subsequent attack feed through real services")
	// A prepared war's first battle response already has a hit. The real
	// service must publish it immediately, despite the bulk 30-minute setting.
	transitionScenario.Store(true)
	preparation.Store(true)
	attack.Store(false)
	must(cache.Do(ctx, cache.B().Del().Key("cwl-discovery:cwlstate:#PYL", "cwl-discovery:cwlwar:CWLP:#PYL").Build()).Error())
	// This is a new war, not a rewind of the previous battle. Wait for the
	// persisted preparation baseline rather than an unrelated queued panel.
	stop = run()
	wait(ctx, "persisted preparation snapshot", func() bool {
		raw, err := cache.Do(ctx, cache.B().Get().Key("cwl-discovery:cwlwar:CWLQ:#PYL").Build()).AsBytes()
		if err != nil {
			return false
		}
		decoded, err := utils.Decompress(raw)
		if err != nil {
			return false
		}
		var snapshot struct {
			State string `json:"state"`
		}
		return json.Unmarshal(decoded, &snapshot) == nil && snapshot.State == "preparation"
	})
	const groupKey = "cwl-discovery:cwlstate:#PYL"
	wait(ctx, "persisted preparation group", func() bool {
		exists, err := cache.Do(ctx, cache.B().Exists().Key(groupKey).Build()).AsInt64()
		return err == nil && exists == 1
	})
	preparedGroup, e := cache.Do(ctx, cache.B().Get().Key(groupKey).Build()).AsBytes()
	must(e)
	startsBeforeTransition := battleStarts.Load()
	preparation.Store(false)
	wait(ctx, "first battle attack delivered", func() bool { return earlyFeeds.Load() > 0 })
	stop()
	check(earlyFeeds.Load() == 1, "first battle hit was duplicated")
	check(battleStarts.Load() == startsBeforeTransition+1, "battle transition did not announce exactly once")
	// The war snapshot can commit before a failed group refresh. Replay the
	// previous group checkpoint while keeping the committed inWar snapshot.
	must(cache.Do(ctx, cache.B().Set().Key(groupKey).Value(valkey.BinaryString(preparedGroup)).Build()).Error())
	attack.Store(true)
	mixedRound.Store(true)
	previousFeeds := feeds.Load()
	stop = run()
	wait(ctx, "new battle hit after replaying the stale group checkpoint", func() bool { return feeds.Load() > previousFeeds })
	wait(ctx, "group refresh keeps the tracked war in battle", func() bool {
		raw, err := cache.Do(ctx, cache.B().Get().Key(groupKey).Build()).AsBytes()
		if err != nil {
			return false
		}
		decoded, err := utils.Decompress(raw)
		if err != nil {
			return false
		}
		var state struct {
			BattleTag      string `json:"battle_war_tag"`
			PreparationTag string `json:"preparation_war_tag"`
		}
		return json.Unmarshal(decoded, &state) == nil && state.BattleTag == "#CWLQ" && state.PreparationTag == ""
	})
	stop()
	check(battleStarts.Load() == startsBeforeTransition+1, "stale group checkpoint repeated the CWL battle start")
	fmt.Println("PASS stale group checkpoint preserves new attacks and does not repeat the CWL start alert")
	fmt.Println("PASS preparation-to-battle publishes first hit once without waiting for bulk CWL sync")
	mixedRound.Store(false)
	transitionScenario.Store(false)
	attack.Store(false)

	// A terminal snapshot from last month must not suppress this month's group.
	stale, _ := json.Marshal(map[string]any{"season": previousSeason, "group_state": "ended", "ended": true})
	must(cache.Do(ctx, cache.B().Set().Key("cwl-discovery:cwlstate:#PYL").Value(valkey.BinaryString(utils.Compress(stale))).Build()).Error())
	beforeRediscovery := groups.Load()
	stop = run()
	wait(ctx, "previous-season rediscovery", func() bool { return groups.Load() > beforeRediscovery })
	stop()
	fmt.Println("PASS previous-season terminal state rediscovers current CWL")
	// Receiving last month's ended league group after month rollover must not
	// persist ended=true or last month's raw payload under the current season.
	must(cache.Do(ctx, cache.B().Del().Key(groupKey).Build()).Error())
	previousSeasonEndedGroup.Store(true)
	beforePrevGroup := groups.Load()
	stop = run()
	wait(ctx, "previous-season ended API response persisted", func() bool {
		if groups.Load() <= beforePrevGroup {
			return false
		}
		exists, err := cache.Do(ctx, cache.B().Exists().Key(groupKey).Build()).AsInt64()
		return err == nil && exists == 1
	})
	stop()
	previousSeasonEndedGroup.Store(false)
	rawPrevState, e := cache.Do(ctx, cache.B().Get().Key(groupKey).Build()).AsBytes()
	must(e)
	decodedPrevState, e := utils.Decompress(rawPrevState)
	must(e)
	var prevState struct {
		Season     string          `json:"season"`
		GroupState string          `json:"group_state"`
		Ended      bool            `json:"ended"`
		NoSpin     bool            `json:"no_spin"`
		GroupRaw   json.RawMessage `json:"group_raw"`
	}
	must(json.Unmarshal(decodedPrevState, &prevState))
	check(prevState.Season == now.Format("2006-01"), "previous-season ended response stored wrong season")
	check(prevState.GroupState == "notInWar", "previous-season ended response carried stale group_state: "+prevState.GroupState)
	check(!prevState.Ended, "previous-season ended response poisoned current season with ended=true")
	check(len(prevState.GroupRaw) == 0, "previous-season ended response retained prior-season group_raw")
	check(prevState.NoSpin == (now.UTC().Day() > 3), "previous-season ended response set unexpected no_spin")
	fmt.Println("PASS previous-season ended API response does not poison current season state")
	// A poisoned snapshot already stored in Valkey (current season + ended=true
	// with prior-season group_raw) must self-heal and deliver the active panel and war log.
	poisoned, _ := json.Marshal(map[string]any{
		"season":           now.Format("2006-01"),
		"group_state":      "ended",
		"ended":            true,
		"group_checked_at": now.Add(-24 * time.Hour),
		"group_raw":        map[string]any{"season": previousSeason + "-01", "state": "ended"},
	})
	must(cache.Do(ctx, cache.B().Set().Key(groupKey).Value(valkey.BinaryString(utils.Compress(poisoned))).Build()).Error())
	must(cache.Do(ctx, cache.B().Del().Key("cwl-discovery:cwlwar:CWLP:#PYL").Build()).Error())
	_, e = db.Exec(ctx, `UPDATE server_logs SET active_war_id = NULL, message_id = NULL WHERE server_id = $1 AND clan_tag = '#PYL' AND type = 'war_panel'`, guild)
	must(e)
	groupsBeforeHeal := groups.Load()
	panelsBeforeHeal := panels.Load()
	startsBeforeHeal := battleStarts.Load()
	stop = run()
	wait(ctx, "poisoned snapshot self-heals and delivers war panel and war log", func() bool {
		return groups.Load() > groupsBeforeHeal && panels.Load() > panelsBeforeHeal && battleStarts.Load() > startsBeforeHeal
	})
	wait(ctx, "self-healed snapshot stores active current-season battle", func() bool {
		raw, err := cache.Do(ctx, cache.B().Get().Key(groupKey).Build()).AsBytes()
		if err != nil {
			return false
		}
		decoded, err := utils.Decompress(raw)
		if err != nil {
			return false
		}
		var state struct {
			Season     string `json:"season"`
			GroupState string `json:"group_state"`
			Ended      bool   `json:"ended"`
			BattleTag  string `json:"battle_war_tag"`
		}
		return json.Unmarshal(decoded, &state) == nil && state.Season == now.Format("2006-01") && state.GroupState == "inWar" && !state.Ended && state.BattleTag == "#CWLP"
	})
	stop()
	fmt.Println("PASS poisoned current-season ended snapshot self-heals and restores war panel and war log")
	// During a round rollover, Supercell can expose Round N+1 in preparation
	// while Round N's war response lags in preparation. Tracking must keep
	// polling Round N without hijacking the war panel onto Round N+1.
	rolloverLagScenario.Store(true)
	rolloverBattleReady.Store(false)
	must(cache.Do(ctx, cache.B().Del().Key(groupKey, "cwl-discovery:cwlwar:CWLR1:#PYL", "cwl-discovery:cwlwar:CWLR2:#PYL").Build()).Error())
	priorWarID := fmt.Sprintf("#PYLv#PRIOR-%d", now.Add(-48*time.Hour).Unix())
	_, e = db.Exec(ctx, `UPDATE server_logs SET active_war_id = $2, message_id = '999999999999992990' WHERE server_id = $1 AND clan_tag = '#PYL' AND type = 'war_panel'`, guild, priorWarID)
	must(e)
	stop = run()
	wait(ctx, "rollover lag retains previous round in preparation_war_tag", func() bool {
		raw, err := cache.Do(ctx, cache.B().Get().Key(groupKey).Build()).AsBytes()
		if err != nil {
			return false
		}
		decoded, err := utils.Decompress(raw)
		if err != nil {
			return false
		}
		var state struct {
			BattleTag      string `json:"battle_war_tag"`
			PreparationTag string `json:"preparation_war_tag"`
		}
		return json.Unmarshal(decoded, &state) == nil && state.BattleTag == "" && state.PreparationTag == "#CWLR1"
	})
	time.Sleep(300 * time.Millisecond)
	var activeAfterLag string
	must(db.QueryRow(ctx, `SELECT COALESCE(active_war_id, '') FROM server_logs WHERE server_id = $1 AND clan_tag = '#PYL' AND type = 'war_panel'`, guild).Scan(&activeAfterLag))
	check(activeAfterLag == priorWarID, "round 2+ preparation prematurely overwrote war_panel: "+activeAfterLag)
	rolloverBattleReady.Store(true)
	expectedRound1ID := fmt.Sprintf("#PYLv#PYR1-%d", now.Add(-24*time.Hour).Unix())
	wait(ctx, "lagged round transitions to battle and updates war_panel", func() bool {
		var currentID string
		if err := db.QueryRow(ctx, `SELECT COALESCE(active_war_id, '') FROM server_logs WHERE server_id = $1 AND clan_tag = '#PYL' AND type = 'war_panel'`, guild).Scan(&currentID); err != nil {
			return false
		}
		return currentID == expectedRound1ID
	})
	wait(ctx, "group refresh tracks both active battle and next preparation", func() bool {
		raw, err := cache.Do(ctx, cache.B().Get().Key(groupKey).Build()).AsBytes()
		if err != nil {
			return false
		}
		decoded, err := utils.Decompress(raw)
		if err != nil {
			return false
		}
		var state struct {
			BattleTag      string `json:"battle_war_tag"`
			PreparationTag string `json:"preparation_war_tag"`
		}
		return json.Unmarshal(decoded, &state) == nil && state.BattleTag == "#CWLR1" && state.PreparationTag == "#CWLR2"
	})
	stop()
	rolloverLagScenario.Store(false)
	rolloverBattleReady.Store(false)
	fmt.Println("PASS CWL round rollover lag keeps polling current round and does not hijack war panel onto tomorrow's prep")
	// A war_panel row already locked onto tomorrow's overlapping CWL prep
	// (oldPrep > newPrep && oldPrep < liveBattleEndTime) must self-heal when
	// a live inWar event arrives.
	futurePrepID := fmt.Sprintf("#PYLv#FUTURE-%d", now.Unix())
	_, e = db.Exec(ctx, `UPDATE server_logs SET active_war_id = $2, message_id = '999999999999992999' WHERE server_id = $1 AND clan_tag = '#PYL' AND type = 'war_panel'`, guild, futurePrepID)
	must(e)
	must(cache.Do(ctx, cache.B().Del().Key(groupKey, "cwl-discovery:cwlwar:CWLP:#PYL").Build()).Error())
	expectedBattleID := fmt.Sprintf("#PYLv#PYQ-%d", now.Add(-25*time.Hour).Unix())
	stop = run()
	wait(ctx, "live battle replaces war_panel locked on future overlapping prep", func() bool {
		var currentID string
		if err := db.QueryRow(ctx, `SELECT COALESCE(active_war_id, '') FROM server_logs WHERE server_id = $1 AND clan_tag = '#PYL' AND type = 'war_panel'`, guild).Scan(&currentID); err != nil {
			return false
		}
		return currentID == expectedBattleID
	})
	stop()
	fmt.Println("PASS war_panel locked on future overlapping CWL prep self-heals to live battle")
	// Known nonparticipants stay suppressed after signup instead of being fetched every cycle.
	terminal, _ := json.Marshal(map[string]any{"season": now.Format("2006-01"), "group_state": "notInWar", "no_spin": true})
	must(cache.Do(ctx, cache.B().Set().Key("cwl-discovery:cwlstate:#PYL").Value(valkey.BinaryString(utils.Compress(terminal))).Build()).Error())
	before := groups.Load()
	stop = run()
	time.Sleep(1200 * time.Millisecond)
	stop()
	check(groups.Load() == before, "known nonparticipant was polled again")
	fmt.Println("PASS current-season nonparticipant remains suppressed; no production calls")
	stopDelivery()
	select {
	case <-deliveryDone:
	case <-ctx.Done():
		panic("delivery did not stop")
	}
}
