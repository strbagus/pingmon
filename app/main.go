package main

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed index.html favicon.svg
var staticFS embed.FS

type Target struct {
	Label string `json:"label"`
	IP    string `json:"ip"`
}

type PingResult struct {
	TS       int64    `json:"ts"`
	IP       string   `json:"ip"`
	Label    string   `json:"label"`
	Sent     int      `json:"sent"`
	Recv     int      `json:"recv"`
	LossPct  float64  `json:"loss_pct"`
	MinMs    *float64 `json:"min_ms"`
	AvgMs    *float64 `json:"avg_ms"`
	MaxMs    *float64 `json:"max_ms"`
	JitterMs *float64 `json:"jitter_ms"`
	Up       bool     `json:"up"`
}

type SeriesPoint struct {
	TS       int64    `json:"ts"`
	LossPct  float64  `json:"loss_pct"`
	MinMs    *float64 `json:"min_ms"`
	AvgMs    *float64 `json:"avg_ms"`
	MaxMs    *float64 `json:"max_ms"`
	JitterMs *float64 `json:"jitter_ms"`
	NoData   bool     `json:"no_data,omitempty"`
}

type TargetSummary struct {
	Samples     int      `json:"samples"`
	UptimePct   float64  `json:"uptime_pct"`
	OutageCount int      `json:"outage_count"`
	DowntimeSec int64    `json:"downtime_sec"`
	AvgMs       *float64 `json:"avg_ms"`
	MinMs       *float64 `json:"min_ms"`
	MaxMs       *float64 `json:"max_ms"`
	P95Ms       *float64 `json:"p95_ms"`
	AvgLossPct  float64  `json:"avg_loss_pct"`
}

type OutageEvent struct {
	IP          string `json:"ip"`
	Label       string `json:"label"`
	Reason      string `json:"reason"`
	StartTS     int64  `json:"start_ts"`
	EndTS       int64  `json:"end_ts"`
	DurationSec int64  `json:"duration_sec"`
	Ongoing     bool   `json:"ongoing"`
}

type TargetStats struct {
	IP      string        `json:"ip"`
	Label   string        `json:"label"`
	Latest  *PingResult   `json:"latest"`
	Summary TargetSummary `json:"summary"`
	Series  []SeriesPoint `json:"series"`
}

type StatsResponse struct {
	Range          string        `json:"range"`
	GeneratedAt    int64         `json:"generated_at"`
	RetentionHours int           `json:"retention_hours"`
	Targets        []TargetStats `json:"targets"`
	Outages        []OutageEvent `json:"outages"`
}

var (
	rePackets = regexp.MustCompile(`(\d+)\s+packets transmitted,\s+(\d+)\s+(?:packets\s+)?received`)
	reRTT     = regexp.MustCompile(`(?:rtt|round-trip)\s+min/avg/max/(?:mdev|stddev)\s*=\s*([0-9.]+)/([0-9.]+)/([0-9.]+)/([0-9.]+)\s*ms`)
)

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func parseTargets(raw string) []Target {
	var out []Target
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) == 2 {
			out = append(out, Target{Label: strings.TrimSpace(parts[0]), IP: strings.TrimSpace(parts[1])})
		} else {
			out = append(out, Target{Label: item, IP: item})
		}
	}
	return out
}

func initDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA busy_timeout=5000;",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			db.Close()
			return nil, fmt.Errorf("pragma %s: %w", p, err)
		}
	}
	schema := `
	CREATE TABLE IF NOT EXISTS pings (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		ts INTEGER NOT NULL,
		ip TEXT NOT NULL,
		label TEXT NOT NULL,
		sent INTEGER NOT NULL,
		recv INTEGER NOT NULL,
		loss_pct REAL NOT NULL,
		min_ms REAL,
		avg_ms REAL,
		max_ms REAL,
		jitter_ms REAL
	);
	CREATE INDEX IF NOT EXISTS idx_pings_ts ON pings(ts);
	CREATE INDEX IF NOT EXISTS idx_pings_ip_ts ON pings(ip, ts);`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func probeTarget(ctx context.Context, t Target, count int) PingResult {
	ts := time.Now().Unix()
	res := PingResult{
		TS:      ts,
		IP:      t.IP,
		Label:   t.Label,
		Sent:    count,
		Recv:    0,
		LossPct: 100,
		Up:      false,
	}

	pctx, cancel := context.WithTimeout(ctx, time.Duration(count+3)*time.Second)
	defer cancel()

	cmd := exec.CommandContext(pctx, "ping", "-c", strconv.Itoa(count), "-i", "0.2", "-W", "1", "-q", t.IP)
	outBytes, err := cmd.CombinedOutput()
	out := string(outBytes)

	if m := rePackets.FindStringSubmatch(out); len(m) == 3 {
		if s, e := strconv.Atoi(m[1]); e == nil && s > 0 {
			res.Sent = s
		}
		if r, e := strconv.Atoi(m[2]); e == nil {
			res.Recv = r
		}
		if res.Sent > 0 {
			res.LossPct = float64(res.Sent-res.Recv) * 100.0 / float64(res.Sent)
		}
		res.Up = res.Recv > 0
	} else if err != nil {
		log.Printf("ping %s (%s) unexpected output: %v | %s", t.Label, t.IP, err, strings.TrimSpace(out))
	}

	if m := reRTT.FindStringSubmatch(out); len(m) == 5 {
		minV, e1 := strconv.ParseFloat(m[1], 64)
		avgV, e2 := strconv.ParseFloat(m[2], 64)
		maxV, e3 := strconv.ParseFloat(m[3], 64)
		jitV, e4 := strconv.ParseFloat(m[4], 64)
		if e1 == nil && e2 == nil && e3 == nil && e4 == nil {
			res.MinMs = &minV
			res.AvgMs = &avgV
			res.MaxMs = &maxV
			res.JitterMs = &jitV
		}
	}
	return res
}

func storeResults(db *sql.DB, results []PingResult) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare(`INSERT INTO pings (ts, ip, label, sent, recv, loss_pct, min_ms, avg_ms, max_ms, jitter_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, r := range results {
		if _, err := stmt.Exec(r.TS, r.IP, r.Label, r.Sent, r.Recv, r.LossPct, r.MinMs, r.AvgMs, r.MaxMs, r.JitterMs); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func runProbeCycle(ctx context.Context, db *sql.DB, targets []Target, count int) {
	results := make([]PingResult, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		wg.Add(1)
		go func(idx int, tgt Target) {
			defer wg.Done()
			results[idx] = probeTarget(ctx, tgt, count)
		}(i, t)
	}
	wg.Wait()
	if err := storeResults(db, results); err != nil {
		log.Printf("storeResults error: %v", err)
	}
}

func pruneOld(db *sql.DB, retention time.Duration) {
	cutoff := time.Now().Add(-retention).Unix()
	res, err := db.Exec(`DELETE FROM pings WHERE ts < ?`, cutoff)
	if err != nil {
		log.Printf("prune error: %v", err)
		return
	}
	if n, _ := res.RowsAffected(); n > 0 {
		log.Printf("pruned %d rows older than %s", n, retention)
		_, _ = db.Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
	}
}

func parseRange(q string) (string, time.Duration, int64) {
	switch q {
	case "6h":
		return "6h", 6 * time.Hour, 0
	case "24h":
		return "24h", 24 * time.Hour, 300
	case "7d":
		return "7d", 7 * 24 * time.Hour, 1800
	default:
		return "1h", 1 * time.Hour, 0
	}
}

func queryTargetStats(db *sql.DB, t Target, since int64, bucketSec int64, intervalSec int64) (TargetStats, []OutageEvent, error) {
	tsOut := TargetStats{IP: t.IP, Label: t.Label, Series: []SeriesPoint{}}
	var outages []OutageEvent

	// Latest sample
	var l PingResult
	var minV, avgV, maxV, jitV sql.NullFloat64
	err := db.QueryRow(`SELECT ts, ip, label, sent, recv, loss_pct, min_ms, avg_ms, max_ms, jitter_ms FROM pings WHERE ip = ? ORDER BY ts DESC LIMIT 1`, t.IP).
		Scan(&l.TS, &l.IP, &l.Label, &l.Sent, &l.Recv, &l.LossPct, &minV, &avgV, &maxV, &jitV)
	if err == nil {
		if minV.Valid {
			v := minV.Float64; l.MinMs = &v
		}
		if avgV.Valid {
			v := avgV.Float64; l.AvgMs = &v
		}
		if maxV.Valid {
			v := maxV.Float64; l.MaxMs = &v
		}
		if jitV.Valid {
			v := jitV.Float64; l.JitterMs = &v
		}
		l.Up = l.Recv > 0
		tsOut.Latest = &l
	} else if !errors.Is(err, sql.ErrNoRows) {
		return tsOut, outages, err
	}

	// Raw rows in range for exact summary + outage grouping + optional downsampling
	rows, err := db.Query(`SELECT ts, recv, loss_pct, min_ms, avg_ms, max_ms, jitter_ms FROM pings WHERE ip = ? AND ts >= ? ORDER BY ts ASC`, t.IP, since)
	if err != nil {
		return tsOut, outages, err
	}
	defer rows.Close()

	var avgs []float64
	var upCount, missedSamples int
	var lossSum, avgSum float64
	var minAll, maxAll *float64
	var activeOutage *OutageEvent
	var prevTS int64

	type bucketAcc struct {
		ts      int64
		count   int
		lossSum float64
		rttCnt  int
		avgSum  float64
		jitSum  float64
		minVal  *float64
		maxVal  *float64
		noData  bool
	}
	var buckets []*bucketAcc
	var cur *bucketAcc

	for rows.Next() {
		var ts int64
		var recv int
		var loss float64
		var rMin, rAvg, rMax, rJit sql.NullFloat64
		if err := rows.Scan(&ts, &recv, &loss, &rMin, &rAvg, &rMax, &rJit); err != nil {
			return tsOut, outages, err
		}
		if prevTS > 0 && ts-prevTS > intervalSec*2 {
			if activeOutage != nil {
				activeOutage.EndTS = prevTS + intervalSec
				activeOutage.DurationSec = activeOutage.EndTS - activeOutage.StartTS
				if activeOutage.DurationSec < intervalSec {
					activeOutage.DurationSec = intervalSec
				}
				outages = append(outages, *activeOutage)
				tsOut.Summary.DowntimeSec += activeOutage.DurationSec
				activeOutage = nil
			}
			gapStart := prevTS + intervalSec
			gapDur := ts - gapStart
			if gapDur < intervalSec {
				gapDur = intervalSec
			}
			outages = append(outages, OutageEvent{
				IP:          t.IP,
				Label:       t.Label,
				Reason:      "no_data",
				StartTS:     gapStart,
				EndTS:       ts,
				DurationSec: gapDur,
			})
			tsOut.Summary.DowntimeSec += gapDur
			missedSamples += int(gapDur / intervalSec)

			step := intervalSec
			if bucketSec > step {
				step = bucketSec
			}
			for gts := gapStart; gts < ts; gts += step {
				if bucketSec <= 0 {
					tsOut.Series = append(tsOut.Series, SeriesPoint{TS: gts, LossPct: 100, NoData: true})
				} else {
					bts := (gts / bucketSec) * bucketSec
					if cur == nil || cur.ts != bts {
						cur = &bucketAcc{ts: bts, count: 1, lossSum: 100, noData: true}
						buckets = append(buckets, cur)
					}
				}
			}
		}
		prevTS = ts

		tsOut.Summary.Samples++
		if recv > 0 {
			upCount++
			if activeOutage != nil {
				activeOutage.EndTS = ts
				activeOutage.DurationSec = activeOutage.EndTS - activeOutage.StartTS
				if activeOutage.DurationSec < intervalSec {
					activeOutage.DurationSec = intervalSec
				}
				outages = append(outages, *activeOutage)
				tsOut.Summary.DowntimeSec += activeOutage.DurationSec
				activeOutage = nil
			}
		} else {
			if activeOutage == nil {
				activeOutage = &OutageEvent{IP: t.IP, Label: t.Label, Reason: "unreachable", StartTS: ts, EndTS: ts}
			} else {
				activeOutage.EndTS = ts
			}
		}
		lossSum += loss
		if rAvg.Valid {
			avgs = append(avgs, rAvg.Float64)
			avgSum += rAvg.Float64
		}
		if rMin.Valid {
			if minAll == nil || rMin.Float64 < *minAll {
				v := rMin.Float64; minAll = &v
			}
		}
		if rMax.Valid {
			if maxAll == nil || rMax.Float64 > *maxAll {
				v := rMax.Float64; maxAll = &v
			}
		}

		if bucketSec <= 0 {
			pt := SeriesPoint{TS: ts, LossPct: loss}
			if rMin.Valid { v := rMin.Float64; pt.MinMs = &v }
			if rAvg.Valid { v := rAvg.Float64; pt.AvgMs = &v }
			if rMax.Valid { v := rMax.Float64; pt.MaxMs = &v }
			if rJit.Valid { v := rJit.Float64; pt.JitterMs = &v }
			tsOut.Series = append(tsOut.Series, pt)
		} else {
			bts := (ts / bucketSec) * bucketSec
			if cur == nil || cur.ts != bts {
				cur = &bucketAcc{ts: bts}
				buckets = append(buckets, cur)
			}
			cur.count++
			cur.lossSum += loss
			if rAvg.Valid {
				cur.rttCnt++
				cur.avgSum += rAvg.Float64
			}
			if rJit.Valid {
				cur.jitSum += rJit.Float64
			}
			if rMin.Valid && (cur.minVal == nil || rMin.Float64 < *cur.minVal) {
				v := rMin.Float64; cur.minVal = &v
			}
			if rMax.Valid && (cur.maxVal == nil || rMax.Float64 > *cur.maxVal) {
				v := rMax.Float64; cur.maxVal = &v
			}
		}
	}

	if activeOutage != nil {
		activeOutage.Ongoing = true
		activeOutage.DurationSec = (activeOutage.EndTS - activeOutage.StartTS) + intervalSec
		outages = append(outages, *activeOutage)
		tsOut.Summary.DowntimeSec += activeOutage.DurationSec
	}
	tsOut.Summary.OutageCount = len(outages)

	if bucketSec > 0 {
		for _, b := range buckets {
			pt := SeriesPoint{
				TS:      b.ts,
				LossPct: b.lossSum / float64(b.count),
				MinMs:   b.minVal,
				MaxMs:   b.maxVal,
				NoData:  b.noData,
			}
			if b.rttCnt > 0 {
				a := b.avgSum / float64(b.rttCnt)
				j := b.jitSum / float64(b.rttCnt)
				pt.AvgMs = &a
				pt.JitterMs = &j
			}
			tsOut.Series = append(tsOut.Series, pt)
		}
	}

	if tsOut.Summary.Samples > 0 {
		totalExpected := tsOut.Summary.Samples + missedSamples
		tsOut.Summary.UptimePct = float64(upCount) * 100.0 / float64(totalExpected)
		tsOut.Summary.AvgLossPct = lossSum / float64(tsOut.Summary.Samples)
		tsOut.Summary.MinMs = minAll
		tsOut.Summary.MaxMs = maxAll
	}
	if len(avgs) > 0 {
		a := avgSum / float64(len(avgs))
		tsOut.Summary.AvgMs = &a
		sort.Float64s(avgs)
		pIdx := int(float64(len(avgs)-1) * 0.95)
		p95 := avgs[pIdx]
		tsOut.Summary.P95Ms = &p95
	}
	return tsOut, outages, nil
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[pingmon] ")

	targets := parseTargets(envOr("TARGETS", "source (rtrwnet)=192.168.100.1,bridge (powerbeam)=192.168.100.240,router=192.168.99.1"))
	pingCount, err := strconv.Atoi(envOr("PING_COUNT", "5"))
	if err != nil || pingCount < 1 {
		pingCount = 5
	}
	interval, err := time.ParseDuration(envOr("PING_INTERVAL", "60s"))
	if err != nil || interval < 5*time.Second {
		interval = 60 * time.Second
	}
	retention, err := time.ParseDuration(envOr("RETENTION", "168h"))
	if err != nil || retention < time.Hour {
		retention = 168 * time.Hour
	}
	dbPath := envOr("DB_PATH", "/data/pingmon.db")
	port := envOr("PORT", "8080")

	db, err := initDB(dbPath)
	if err != nil {
		log.Fatalf("initDB failed: %v", err)
	}
	defer db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Initial probe + retention prune
	pruneOld(db, retention)
	runProbeCycle(ctx, db, targets, pingCount)

	go func() {
		probeTicker := time.NewTicker(interval)
		pruneTicker := time.NewTicker(time.Hour)
		defer probeTicker.Stop()
		defer pruneTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-probeTicker.C:
				runProbeCycle(ctx, db, targets, pingCount)
			case <-pruneTicker.C:
				pruneOld(db, retention)
			}
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/api/stats", func(w http.ResponseWriter, r *http.Request) {
		rangeName, dur, bucketSec := parseRange(r.URL.Query().Get("range"))
		since := time.Now().Add(-dur).Unix()
		resp := StatsResponse{
			Range:          rangeName,
			GeneratedAt:    time.Now().Unix(),
			RetentionHours: int(retention.Hours()),
			Targets:        make([]TargetStats, 0, len(targets)),
			Outages:        make([]OutageEvent, 0),
		}
		intervalSec := int64(interval.Seconds())
		for _, t := range targets {
			ts, outages, err := queryTargetStats(db, t, since, bucketSec, intervalSec)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			resp.Targets = append(resp.Targets, ts)
			resp.Outages = append(resp.Outages, outages...)
		}
		sort.Slice(resp.Outages, func(i, j int) bool {
			return resp.Outages[i].StartTS > resp.Outages[j].StartTS
		})
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.Handle("/", http.FileServer(http.FS(staticFS)))

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	log.Printf("listening on :%s, monitoring %d targets every %s (retention %s)", port, len(targets), interval, retention)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server error: %v", err)
	}
}
