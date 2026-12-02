// qs-mirror is the sidecar the CNPG-I plugin injects into every instance Pod.
// It is the long-running production form of what qs-phase1 and qs-phase2 proved
// in harness form: bootstrap by snapshot, stream pgoutput, apply with DDL
// barriers, and gate readiness on freshness.
//
// The one behaviour that is new here, and the reason this is not just the
// harness with a loop around it, is ROLE. The same Pod spec runs on every
// instance, so the sidecar has to work out for itself whether this node is a
// replica (build the mirror) or the primary (stand down), and it has to notice
// when that changes underneath it. Promotion is not an event we are told about;
// it is a fact we observe.
//
// Configuration is entirely environment, set by internal/plugin/lifecycle.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/howlerops/pg_quicksilver/go/internal/changestream"
	"github.com/howlerops/pg_quicksilver/go/internal/ddl"
	"github.com/howlerops/pg_quicksilver/go/internal/health"
	"github.com/howlerops/pg_quicksilver/go/internal/mirror"
	"github.com/howlerops/pg_quicksilver/go/internal/pgtext"
)

type options struct {
	cluster      string
	mode         string
	ingest       string
	tables       []string
	slot         string // this Pod's own slot; see slotname.go
	slotBase     string // the configured name it was derived from
	publication  string
	mirrorPath   string
	freshnessSLO time.Duration
	primaryHost  string
	primaryPort  string
	localPort    string
	database     string
	user         string
	password     string
	podName      string
	localSocket  string
	healthAddr   string
}

func loadOptions() options {
	o := options{
		cluster:     env("QS_CLUSTER", ""),
		mode:        env("QS_MODE", "shadow"),
		ingest:      env("QS_INGEST", "logical"),
		slot:        env("QS_SLOT", "quicksilver"),
		publication: env("QS_PUBLICATION", "quicksilver"),
		mirrorPath:  env("QS_MIRROR_PATH", "/var/lib/postgresql/data/quicksilver"),
		primaryHost: env("QS_PRIMARY_HOST", ""),
		primaryPort: env("QS_PRIMARY_PORT", "5432"),
		localPort:   env("QS_LOCAL_PORT", "5432"),
		database:    env("QS_DATABASE", "app"),
		user:        env("QS_PGUSER", "postgres"),
		password:    env("QS_PGPASSWORD", ""),
		podName:     env("QS_POD_NAME", ""),
		localSocket: env("QS_LOCAL_SOCKET_DIR", "/controller/run"),
		healthAddr:  env("QS_HEALTH_ADDR", ":9188"), // NOT 9187: CNPG's instance manager owns that
	}
	for _, t := range strings.Split(env("QS_TABLES", ""), ",") {
		if t = strings.TrimSpace(t); t != "" {
			o.tables = append(o.tables, t)
		}
	}
	d, err := time.ParseDuration(env("QS_FRESHNESS_SLO", "30s"))
	if err != nil {
		d = 30 * time.Second
	}
	o.freshnessSLO = d
	// QS_SLOT is the same on every Pod; the slot must not be.
	o.slotBase = o.slot
	o.slot = podSlotName(o.slotBase, o.podName)
	return o
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func (o options) primaryDSN() string {
	dsn := fmt.Sprintf("postgres://%s@%s:%s/%s", o.user, o.primaryHost, o.primaryPort, o.database)
	if o.password != "" {
		dsn = fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
			o.user, o.password, o.primaryHost, o.primaryPort, o.database)
	}
	// Pinned: the mirror stores the TEXT PostgreSQL renders, and that text is a
	// property of the session, not of the value. See internal/pgtext.
	return pgtext.PinDSN(dsn + "?sslmode=prefer")
}

// localDSN talks to the PostgreSQL in this same Pod over its unix socket. It is
// used for one thing only — asking whether this node is in recovery — so it
// deliberately does not carry a password: peer authentication on the socket is
// both sufficient and the only thing available before the app secret is read.
func (o options) localDSN() string {
	return pgtext.PinDSN(fmt.Sprintf("postgres://postgres@/%s?host=%s&port=%s",
		o.database, o.localSocket, o.localPort))
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	o := loadOptions()
	changestream.SpoolDir = filepath.Join(o.mirrorPath, ".spool")
	logMemorySizing(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Before anything else that takes time: whatever this node's reports say from a
	// previous sidecar process is not an answer about this one (blank.go).
	blankAtStart(ctx, log, o)

	// Optional pprof, off unless asked for. Profiling the apply path in place
	// is how the O(table)-per-batch costs in docs/18 were found; guessing at
	// them produced two wrong fixes first.
	if addr := os.Getenv("QS_DEBUG_ADDR"); addr != "" {
		go func() {
			log.Info("pprof listening", "addr", addr)
			_ = http.ListenAndServe(addr, nil)
		}()
		// Blocking and mutex profiles cost something on every contended
		// operation, so they are opt-in on top of the pprof endpoint:
		// QS_PROFILE_BLOCK_NS=1000 records every block of a microsecond or
		// more; QS_PROFILE_MUTEX=5 samples one contention in five.
		if n, err := strconv.Atoi(os.Getenv("QS_PROFILE_BLOCK_NS")); err == nil && n > 0 {
			runtime.SetBlockProfileRate(n)
		}
		if n, err := strconv.Atoi(os.Getenv("QS_PROFILE_MUTEX")); err == nil && n > 0 {
			runtime.SetMutexProfileFraction(n)
		}
	}

	h := health.New(o.freshnessSLO)
	if _, err := h.Serve(o.healthAddr); err != nil {
		log.Error("health server", "err", err)
		os.Exit(1)
	}
	log.Info("quicksilver mirror starting",
		"cluster", o.cluster, "pod", o.podName, "mode", o.mode,
		"ingest", o.ingest, "tables", o.tables, "slo", o.freshnessSLO,
		"slot", o.slot, "configured_slot", o.slotBase)
	if o.podName == "" {
		log.Warn("QS_POD_NAME is not set, so the replication slot is not unique to "+
			"this sidecar; a second sidecar given the same QS_SLOT would share one "+
			"cursor with it and silently miss rows", "slot", o.slot)
	}

	if o.mode == "off" {
		log.Info("mode: off — not building a mirror; idling so the Pod stays healthy")
		<-ctx.Done()
		return
	}
	if o.ingest != "logical" {
		log.Error("unsupported ingest mode", "ingest", o.ingest)
		os.Exit(1)
	}
	// Join domains (experimental, off unless QS_JOIN_DOMAINS is set).
	specs, maxKeys, err := joinDomainSettings()
	if err != nil {
		log.Error("join domains", "err", err)
		os.Exit(1)
	}
	joinDomainSpecs, joinDomainMax = specs, maxKeys

	if err := openLake(ctx, log, o, h); err != nil {
		log.Error("QS_DUCKLAKE is on and the lake cannot be opened", "err", err)
		os.Exit(1)
	}
	if lake != nil {
		defer lake.Close()
	}
	// pg_quicksilver, if the database has it (extension.go). The reporter is
	// its own goroutine with its own connection to the local server.
	ext = newExtLink(log, o)
	h.AddMetrics(ext.Metrics)
	go ext.run(ctx)
	go ext.runJoins(ctx)
	h.AddMetrics(pumpWakes.Metrics)
	h.AddMetrics(spool.Metrics)
	h.AddMetrics(legacy.Metrics)
	jan := newJanitor(log, o)
	h.AddMetrics(jan.Metrics)
	h.AddMetrics(joinDomainMetrics.Metrics)

	// Halted tables, from the manifests, BEFORE anything connects. Opening a
	// table needs the source's catalog, and a probe that waits for the source
	// to answer reports "still bootstrapping" about a Pod whose real condition
	// is on its own disk and will not pass by itself.
	h.SetServeWithHalted(serveWithHalted())
	h.SetTables(len(o.tables))
	for _, qualified := range o.tables {
		schema, name, ok := strings.Cut(qualified, ".")
		if !ok {
			continue // runMirror reports it
		}
		if reason := mirror.HaltedOnDisk(o.mirrorPath, schema, name); reason != "" {
			h.SetHalted(qualified, reason)
			log.Error("table is halted in its manifest and stays out of service",
				"table", qualified, "reason", reason,
				"serve_with_halted_tables", serveWithHalted())
		}
	}

	supervise(ctx, log, o, h, jan)
}

// supervise is the outer loop. It owns exactly two decisions: what role this
// node currently has, and how long to wait before trying again after a failure.
func supervise(ctx context.Context, log *slog.Logger, o options, h *health.Health, jan *janitor) {
	backoff := time.Second
	wasPrimary := false
	// The local socket is not there yet for the first seconds of a Pod's life:
	// this is a native sidecar, so it starts BEFORE PostgreSQL. Logging that at
	// WARN on every 5-second tick produced a hundred identical lines in eight
	// minutes on the first real cluster run, and buried the one line that
	// mattered. Say it once, then again only when the answer changes.
	var lastRoleErr string
	// Counts failed attempts that cannot be decoded, and the last slot recovery
	// (slotrecover.go). The record of that recovery survives a restart.
	rec := &slotRecovery{}
	rec.restore(o.mirrorPath)

	for ctx.Err() == nil {
		primary, err := isPrimary(ctx, o)
		switch {
		case err != nil:
			if msg := err.Error(); msg != lastRoleErr {
				log.Warn("cannot determine local role; waiting for the local PostgreSQL",
					"err", err)
				lastRoleErr = msg
			}
			sleep(ctx, 5*time.Second)
			continue

		case primary:
			lastRoleErr = ""
			if !wasPrimary {
				log.Info("this node is the primary — standing down; the mirror is built on replicas")
				// A node that just became the primary carries the standby
				// settings it inherited, and one of them stops logical decoding
				// dead: synchronized_standby_slots still names the physical slot
				// the OLD primary held for this node. Decoding then waits
				// forever, with a warning in the log and no error to any client
				// (docs/15). Nothing else clears it, so we do.
				if err := clearStaleSyncSlots(ctx, o, log); err != nil {
					log.Warn("could not reconcile synchronized_standby_slots", "err", err)
				}
				releaseOwnSlot(ctx, o, log, "this node was promoted and no longer consumes it")
				// Its reports are from its standby days: the mirror they describe
				// is no longer kept up, and nothing on this node may read it (blank.go).
				if err := blankLocal(ctx, o, o.tables); err != nil {
					log.Warn("could not clear this node's reports after promotion; a stale mirror "+
						"may still answer reads on this node until it ages past max_lag", "err", err)
				}
				wasPrimary = true
			}
			// /readyz says so, instead of the last applied LSN and its lag (the
			// health package keeps the probe at 200 for a primary).
			h.SetStoodDown(true)
			h.RecordCaughtUp() // a node that builds no mirror is never stale
			// The primary is where every Quicksilver slot of this cluster
			// lives, and this instance is the only one with a superuser
			// socket to it and nothing else to do (janitor.go).
			jan.maybeRun(ctx)
			sleep(ctx, primaryPoll)
			continue
		}

		wasPrimary = false
		h.SetStoodDown(false)
		err = runMirror(ctx, log, o, h)
		if ctx.Err() != nil {
			return
		}
		// The slot guard fires from inside the apply loop, which cannot drop
		// the slot while its own stream is holding it. So the drop happens
		// here, once that stream is gone — and it must happen before the retry,
		// or the next start resumes the same runaway slot and the primary keeps
		// filling up.
		if errors.Is(err, ErrSlotTooFar) {
			dropSlot(ctx, o, log)
		}
		// ErrHalted now means EVERY table is halted: one halted table among
		// several is skipped and the stream carries on, confirming as it goes
		// (halt.go). With none left there is nothing to stream for, so nothing
		// confirms the slot and nothing guards it either: the guard lives in
		// the pump. Left alone the slot pins WAL on the primary for as long as
		// the halt lasts, and each table is rebuilt from a snapshot regardless.
		// So the slot goes now. Once is enough; dropSlot is quiet when there
		// is nothing to drop. The next attempt re-reads the manifests, which
		// is also how a rebuild request is noticed without a restart here.
		if errors.Is(err, ErrHalted) {
			dropSlot(ctx, o, log)
		}
		// A slot that cannot be decoded stays that way: its restart point only
		// moves when it is confirmed. After a few identical failures with no
		// progress this drops THIS Pod's slot, and the next attempt snapshots
		// (slotrecover.go). Anything else is the ordinary retry below.
		if err != nil && ctx.Err() == nil && rec.afterFailedAttempt(ctx, log, o, h, err) {
			backoff = time.Second
		}
		log.Error("mirror stopped", "err", err, "retry_in", backoff)
		sleep(ctx, backoff)
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

// ErrHalted is runMirror or pump stopping because EVERY table's manifest records
// a durable halt. See supervise for what happens to the slot.
var ErrHalted = errors.New("the mirror is halted")

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func isPrimary(ctx context.Context, o options) (bool, error) {
	conn, err := pgx.Connect(ctx, o.localDSN())
	if err != nil {
		return false, err
	}
	defer conn.Close(ctx)
	var inRecovery bool
	if err := conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
		return false, err
	}
	return !inRecovery, nil
}

// roleWatch answers "has this node been promoted?" without opening a connection
// to ask.
//
// The apply loop asks once per tick, and the version above CONNECTS every time:
// five PostgreSQL backends a second at the 200 ms interval, and far more during
// a drain, where the ticker refires in a millisecond. It did not show up while
// ticks were huge, because one connection amortised over fifteen seconds of
// apply is nothing. Bounding the tick made it the dominant per-tick cost and
// took 13% off the drain rate — the cap did not cost that throughput, this did.
//
// The connection is reused and reopened on error. The QUESTION is asked exactly
// as often as before, so the window in which a promoted node could keep
// streaming is unchanged; only the cost of asking is gone.
type roleWatch struct {
	o    options
	conn *pgx.Conn
}

func (r *roleWatch) isPrimary(ctx context.Context) (bool, error) {
	inRecovery, _, err := r.state(ctx)
	return !inRecovery, err
}

// state is isPrimary and the standby's replay position in one query: the
// replay gate needs both once per tick, and asking twice would double the
// round trips. replay is 0 when the node has replayed nothing (NULL), and is
// meaningful only in recovery.
func (r *roleWatch) state(ctx context.Context) (inRecovery bool, replay uint64, err error) {
	if r.conn == nil || r.conn.IsClosed() {
		c, err := pgx.Connect(ctx, r.o.localDSN())
		if err != nil {
			return false, 0, err
		}
		r.conn = c
	}
	var rep *string
	if err := r.conn.QueryRow(ctx,
		"SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()::text").Scan(&inRecovery, &rep); err != nil {
		// A broken connection must not read as "not promoted". Drop it so the
		// next tick reconnects, and report the error rather than a guess.
		_ = r.conn.Close(ctx)
		r.conn = nil
		return false, 0, err
	}
	if rep != nil {
		replay = changestream.ParseLSN(*rep)
	}
	return inRecovery, replay, nil
}

func (r *roleWatch) close(ctx context.Context) {
	if r.conn != nil {
		_ = r.conn.Close(ctx)
		r.conn = nil
	}
}

// clearStaleSyncSlots removes synchronized_standby_slots entries naming slots
// that do not exist on this server. It is deliberately narrow: an entry that
// DOES resolve belongs to a standby this node is legitimately waiting for, and
// removing it would let a logical consumer get ahead of the node that will
// replace this one — which is the data-loss case the setting exists to prevent.
func clearStaleSyncSlots(ctx context.Context, o options, log *slog.Logger) error {
	conn, err := pgx.Connect(ctx, o.localDSN())
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	var raw string
	if err := conn.QueryRow(ctx, "SHOW synchronized_standby_slots").Scan(&raw); err != nil {
		return err
	}
	if strings.TrimSpace(raw) == "" {
		return nil
	}

	var keep []string
	for _, name := range strings.Split(raw, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		var n int
		if err := conn.QueryRow(ctx,
			"SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1", name).Scan(&n); err != nil {
			return err
		}
		if n > 0 {
			keep = append(keep, name)
		} else {
			log.Info("dropping a synchronized_standby_slots entry that does not exist here",
				"slot", name)
		}
	}
	if len(keep) == len(strings.Split(raw, ",")) {
		return nil
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(
		"ALTER SYSTEM SET synchronized_standby_slots = '%s'", strings.Join(keep, ","))); err != nil {
		return err
	}
	_, err = conn.Exec(ctx, "SELECT pg_reload_conf()")
	return err
}

// emptyStandbyWait reports whether the primary's synchronized_standby_slots, as
// SHOW returns it, names no standby at all. It is the condition warnStaleSyncSlots
// reports. Only a replica runs that check (runMirror), and a replica is by
// definition a standby of this primary, so the setting is needed whenever this
// returns true. Whether the value is right is not decided here: a name that
// does not exist is the other failure, and that one is reported separately.
func emptyStandbyWait(raw string) bool {
	return strings.TrimSpace(raw) == ""
}

// warnStaleSyncSlots says out loud when the PRIMARY is configured to hold
// logical decoding back for a slot that does not exist.
//
// This is the same hazard clearStaleSyncSlots fixes, seen from the other side.
// That one runs when this node IS the primary and can repair it. From a replica
// the setting belongs to a server this process does not own, so the only honest
// thing to do is report it — but reporting it matters more here, because this
// is the side where the symptom appears.
//
// The symptom is nothing. A failover slot whose synchronized_standby_slots
// names a missing slot never advances: no error reaches the client, the stream
// stays connected, the snapshot succeeds, /readyz passes, and the mirror simply
// stops gaining rows. It looks exactly like an idle source. docs/15 documents
// the mechanism; this project then spent a suite run rediscovering it, because
// a benchmark script had left the setting behind and nothing said so.
//
// Only slots with failover=true are affected, which is why a quick check with
// an ordinary slot — pg_recvlogical, say — comes back healthy and points the
// investigation away from the cause.
func warnStaleSyncSlots(ctx context.Context, conn *pgx.Conn, slot string, log *slog.Logger) {
	var raw string
	if err := conn.QueryRow(ctx, "SHOW synchronized_standby_slots").Scan(&raw); err != nil {
		return // not fatal: this is a diagnostic, not a dependency
	}
	if emptyStandbyWait(raw) {
		// The opposite hazard to the one above, and no error either. The
		// primary decodes for this slot without waiting for any standby, so
		// after a failover the promoted standby can lack transactions this
		// mirror has already applied (docs/15). Not a stale name: nothing is
		// named at all. Measured with pg_recvlogical in place of the sidecar:
		// the consumer held 200 rows the promoted standby never had.
		log.Warn("synchronized_standby_slots is empty on the primary: no standby holds "+
			"logical decoding back, so after a failover this mirror can hold transactions "+
			"the promoted standby never received, and resume past them",
			"slot", slot,
			"fix", "on the primary: ALTER SYSTEM SET synchronized_standby_slots = '<physical slot of each standby>' "+
				"(the slots CNPG creates for the standbys), then SELECT pg_reload_conf(); name only slots that exist")
		return
	}
	var missing []string
	for _, name := range strings.Split(raw, ",") {
		if name = strings.TrimSpace(name); name == "" {
			continue
		}
		var n int
		if err := conn.QueryRow(ctx,
			"SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1", name).Scan(&n); err != nil {
			return
		}
		if n == 0 {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return
	}
	log.Warn("the primary holds logical decoding back for a slot that does not exist; "+
		"this mirror will connect, pass readiness and then never advance",
		"synchronized_standby_slots", raw,
		"missing", missing,
		"slot", slot,
		"fix", "on the primary: ALTER SYSTEM SET synchronized_standby_slots = '' (or to slots that exist), then SELECT pg_reload_conf()")
}

// runMirror owns one connected lifetime: bootstrap or resume, then stream until
// something breaks. Returning an error is how it asks the supervisor to retry.
func runMirror(ctx context.Context, log *slog.Logger, o options, h *health.Health) error {
	// Nothing this node reports survives the start of an attempt: the reports of
	// the one that failed are cleared before anything is read (blank.go).
	ext.unvouch()
	if err := blankAttempt(ctx, log, o); err != nil {
		return fmt.Errorf("clear this node's reports: %w", err)
	}
	conn, err := pgx.Connect(ctx, o.primaryDSN())
	if err != nil {
		return fmt.Errorf("connect to primary: %w", err)
	}
	defer conn.Close(ctx)

	// Before anything else, because everything after it succeeds either way and
	// the failure it names is silent.
	warnStaleSyncSlots(ctx, conn, o.slot, log)

	if err := ddl.Setup(ctx, conn); err != nil {
		return fmt.Errorf("ddl setup: %w", err)
	}
	published := append(append([]string{}, o.tables...), ddl.LogTable)
	if err := ensurePublication(ctx, conn, o.publication, published); err != nil {
		return fmt.Errorf("publication: %w", err)
	}

	tables := map[string]*mirror.Table{}
	// keyFaults holds, per table, a primary-key or replica-identity cause that
	// the live catalog still has. A rebuild cannot cure it, so it is refused.
	keyFaults := map[string]string{}
	// Every way out of here abandons these Tables: supervise calls runMirror
	// again and that opens new ones. Left open, each kept its key index mapped
	// and a timer that would go on unlinking files in a directory the new
	// Table now owns.
	defer func() {
		for _, t := range tables {
			t.Close()
		}
	}()
	// Join domains, if any are configured. Opened per run, like the tables.
	jd, err := openJoinDomains(log, o.mirrorPath, joinDomainSpecs, joinDomainMax)
	if err != nil {
		return fmt.Errorf("join domains: %w", err)
	}
	defer jd.Close()
	for _, qualified := range o.tables {
		schema, name, ok := strings.Cut(qualified, ".")
		if !ok {
			return fmt.Errorf("table %q is not schema.table", qualified)
		}
		cols, order, err := ddl.LiveColumns(ctx, conn, schema, name)
		if err != nil {
			return fmt.Errorf("read columns for %s: %w", qualified, err)
		}
		keys, err := ddl.PrimaryKeyColumns(ctx, conn, schema, name)
		if err != nil {
			return fmt.Errorf("%s: %w", qualified, err)
		}
		t, err := mirror.NewKeyed(o.mirrorPath, schema, name, keys, cols, order)
		if err != nil {
			return err
		}
		if err := t.AttachJoinDomains(jd); err != nil {
			return fmt.Errorf("%s: %w", qualified, err)
		}
		// The key the files were keyed by, against the catalog's (keychange.go).
		// A table that already halted keeps its reason.
		adopted, fault := t.CheckKeyOnStart()
		if adopted {
			log.Warn("adopted the live primary key: this mirror records no key (written before "+
				"keys were recorded), so a primary key changed while the sidecar was down before "+
				"this version cannot be detected",
				"table", qualified, "key", strings.Join(keys, ","))
		}
		// The replica identity the catalog has now: a NOTHING identity, or one
		// that does not carry the key, is a fault a rebuild does not cure.
		replKind, replCols, err := ddl.ReplicaIdentity(ctx, conn, schema, name)
		if err != nil {
			return fmt.Errorf("%s: %w", qualified, err)
		}
		if identFault := t.KeyFault(keys, replKind, replCols); identFault != "" {
			keyFaults[qualified] = identFault
			if fault == "" {
				fault = identFault
			}
		}
		if fault != "" && t.Halted() == "" {
			if err := t.Halt(fault); err != nil {
				return err
			}
		}
		if t.BackfillDue() {
			// Configured but not complete: the files were written before the
			// domain was attached. Say so, and say what will happen, so it is
			// not mistaken for a domain that does nothing.
			done, total, _ := t.BackfillProgress()
			log.Warn("join domain configured but incomplete: this table's files predate it; "+
				"a background base rewrite (one at a time) adds the companions, then joins use the domain",
				"table", qualified, "join_backfill", fmt.Sprintf("%d of %d files", done, total),
				"why", mirror.JoinBackfillReason)
		}
		lakeAttach(t)
		tables[qualified] = t
	}

	// Legacy-format data, before the halted plan below: an automatic rebuild
	// (QS_AUTO_REBUILD_LEGACY) is a halt plus a REBUILD request, and the plan
	// is what acts on both.
	if err := checkLegacy(log, tables, autoRebuildLegacy()); err != nil {
		return err
	}

	// Halted tables. Durable, so a restart cannot quietly resume one: it stays
	// in `tables` so every loop below can see it and step over it, and it
	// leaves that state in exactly one way — an operator's rebuild request.
	haltedNow, requested := map[string]string{}, map[string]bool{}
	for q, t := range tables {
		haltedNow[q] = t.Halted()
		requested[q] = rebuildRequested(t.Dir)
	}
	// A table with a stored generated column: halted here, whatever its
	// manifest said, and not rebuilt even if asked (halt.go).
	if err := haltGenerated(ctx, log, h, conn, tables, requested); err != nil {
		return err
	}
	for q, t := range tables {
		haltedNow[q] = t.Halted()
	}
	// A rebuild does not cure a replica identity that still does not carry the
	// key: the request is refused, the table stays out of service, and the
	// reason says what to change first.
	for q, reason := range keyFaults {
		if requested[q] && haltedNow[q] != "" {
			log.Error("rebuild refused: the cause is still present", "table", q, "reason", reason)
			_ = os.Remove(filepath.Join(tables[q].Dir, rebuildMarker))
			requested[q] = false
		}
	}
	hplan := planHalted(haltedNow, requested)
	for _, q := range hplan.Stale {
		log.Warn("discarding a rebuild request for a table that is not halted",
			"table", q, "file", filepath.Join(tables[q].Dir, rebuildMarker))
		_ = os.Remove(filepath.Join(tables[q].Dir, rebuildMarker))
	}
	for _, q := range append(append([]string{}, hplan.Stay...), hplan.Rebuild...) {
		h.SetHalted(q, tables[q].Halted())
	}
	// The registry is configuration and a halt is not in it: a halted table keeps
	// its row, and this node stops reading it through its report (observe), at
	// once and before the pump starts.
	ext.observe(tables)
	ext.markDirty()
	ext.reconcile(ctx, conn, tables)
	if len(hplan.Stay) == len(tables) {
		// Before the slot is touched: there is nothing to stream for.
		return errAllHalted(tables)
	}
	rebuilding := map[string]bool{}
	for _, q := range hplan.Rebuild {
		rebuilding[q] = true
		log.Info("rebuild requested for a halted table; it will be re-snapshotted",
			"table", q, "halted_for", tables[q].Halted())
	}

	st, err := changestream.NewStreaming(ctx, o.primaryDSN(), o.slot, o.publication, published)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close(context.WithoutCancel(ctx)) }()
	st.Failover = true
	spool.attach(st)
	defer spool.attach(nil)

	// The timeline this stream reads, before anything is snapshotted or applied:
	// every position recorded from here on carries it (mirror/timeline.go), and
	// the resume decision below checks the recorded ones against this history.
	cur, forks, err := st.Timeline(ctx)
	if err != nil {
		return fmt.Errorf("read the server's timeline: %w", err)
	}
	mirror.SetDecodingTimeline(cur)
	log.Info("decoding on the server's timeline", "timeline", cur, "forks", len(forks))

	consistent, created, err := st.CreateSlot(ctx)
	if err != nil {
		return fmt.Errorf("create slot: %w", err)
	}

	// Three cases, and only one of them is a plain resume:
	//
	//   created + no mirror  -> snapshot at the consistent point (first start)
	//   created + old mirror -> snapshot; the slot is new, so the WAL between
	//                           the mirror's LSN and now is gone. Resuming here
	//                           would leave a hole nothing ever fills.
	//   exists  + mirror     -> resume from the server's confirmed position.
	//
	// The second case is the one that is tempting to skip because the mirror
	// looks populated. It is exactly the silent-data-loss shape.
	if created {
		log.Info("new replication slot; bootstrapping by snapshot", "at", consistent)
		// Readiness stays false throughout. A node whose snapshot is still
		// running has nothing to serve, and its lag reads as zero because lag
		// is measured from process start — so without the bootstrap gate it
		// would join the read endpoint immediately with an empty mirror.
		for q, t := range tables {
			if t.Halted() != "" && !rebuilding[q] {
				continue // halted, and nobody asked: not even a snapshot
			}
			t0 := time.Now()
			n, err := t.Snapshot(ctx, conn, consistent.String())
			if err != nil {
				// A source value this table cannot hold halts the table, here
				// as in the pump; the rest still bootstrap.
				if herr := haltOrFail(log, h, q, t, fmt.Errorf("snapshot %s: %w", q, err)); herr != nil {
					return herr
				}
				continue
			}
			log.Info("snapshot complete", "table", q, "rows", n,
				"seconds", time.Since(t0).Seconds())
			if rebuilding[q] {
				if err := finishRebuild(log, h, q, t); err != nil {
					return err
				}
			}
		}
		if err := st.Start(ctx, consistent); err != nil {
			return err
		}
	} else {
		// The slot existing proves nothing about THIS mirror. Each table is
		// compared with the slot's confirmed position and resumes only if it has
		// reached it; see resume.go for the comparison and for why the snapshot
		// of the ones that have not is taken the way it is.
		//
		// The same path serves a table that joined a slot the others were
		// already using — QS_TABLES gained an entry, or the `tables:` pattern
		// started matching one. That decision used to be per-SLOT, and what it
		// produced was the shape this project keeps finding: 1,010 rows against a
		// source of 6,000, no error, no warning, and a mirror that answers
		// questions.
		//
		// The stream resumes from the slot's older position either way, so a
		// re-snapshotted table depends on the per-table LSN floor in Table.Apply
		// to discard the replayed prefix.
		confirmed, err := slotConfirmedLSN(ctx, conn, o.slot)
		if err != nil {
			return fmt.Errorf("cannot compare the mirror with its slot, so will not resume: %w", err)
		}
		applied := make(map[string]string, len(tables))
		recorded := make(map[string]uint32, len(tables))
		relation := make(map[string]uint32, len(tables))
		current := make(map[string]uint32, len(tables))
		for q, t := range tables {
			// A halted table's applied_lsn stopped when it halted, so the
			// comparison would always say "re-snapshot" — which is the rebuild
			// nobody asked for.
			if t.Halted() != "" {
				continue
			}
			applied[q] = t.State.AppliedLSN
			recorded[q] = t.State.Timeline
			// The relation the source has under the name now, and the one the
			// contents were read from (planIdentity). Read here, before the plan.
			rel, err := mirror.RelationOID(ctx, conn, q)
			if err != nil {
				return fmt.Errorf("cannot read the source relation of %s, so will not resume: %w", q, err)
			}
			current[q] = rel
			relation[q] = t.State.Relation
		}
		// planResume compares with the slot; planTimeline with the server's
		// history; planIdentity with the relation under each name. A table any of
		// them names is re-snapshotted, and says why.
		plan := mergePlans(mergePlans(planResume(applied, confirmed), planTimeline(applied, recorded, cur, forks)),
			planIdentity(relation, current))
		// The rebuilds an operator asked for go through the same path, for the
		// same reason it exists: the stream resumes from the slot's older
		// position, so the table needs a snapshot with an exact LSN floor.
		for _, q := range hplan.Rebuild {
			plan = append(plan, resnapshot{q, "an operator asked for this halted table to be rebuilt (" +
				rebuildMarker + " file)"})
		}
		// A table waiting for its re-snapshot is out of service until that
		// snapshot is taken: readiness says so, and the reporter may not vouch
		// for it (extension.go, awaitRebuild). Whatever way this attempt ends,
		// the mark is taken off again, because the health object outlives the
		// attempt and a table left marked would hold the Pod unready for good.
		// A table already halted is not re-marked here; its halt is its own.
		var awaiting []string
		for _, r := range plan {
			if tables[r.Table].Halted() == "" {
				awaiting = append(awaiting, r.Table)
				h.SetHalted(r.Table, "waiting for a re-snapshot: "+r.Reason)
				ext.awaitRebuild(r.Table, true)
			}
		}
		release := func() {
			for _, q := range awaiting {
				if tables[q].Halted() == "" {
					h.ClearHalted(q)
				}
				ext.awaitRebuild(q, false)
			}
			awaiting = nil
		}
		defer release()
		// resnapshotTables stops at the first table that fails. If that table
		// failed because the source holds something it cannot represent, it is
		// halted (or stays halted) and the others are tried again without it;
		// anything else is the process's problem, as before.
		for len(plan) > 0 {
			err := resnapshotTables(ctx, log, o, conn, tables, plan)
			if err == nil {
				break
			}
			rest := plan[:0:0]
			for _, r := range plan {
				if classifyTableError(err, tables[r.Table].Halted()) == haltTable &&
					strings.Contains(err.Error(), "snapshot "+r.Table+":") {
					if herr := haltOrFail(log, h, r.Table, tables[r.Table], err); herr != nil {
						return herr
					}
					if rebuilding[r.Table] {
						log.Error("the requested rebuild failed and the table stays halted; "+
							"the request is kept, so fix the source and restart to try again",
							"table", r.Table, "err", err)
						delete(rebuilding, r.Table)
					}
					continue
				}
				rest = append(rest, r)
			}
			if len(rest) == len(plan) {
				return err
			}
			plan = rest
		}
		for _, q := range hplan.Rebuild {
			if rebuilding[q] {
				if err := finishRebuild(log, h, q, tables[q]); err != nil {
					return err
				}
			}
		}
		release()
		log.Info("resuming from the existing slot", "slot", o.slot,
			"confirmed", pglogrepl.LSN(confirmed))
		if err := st.Start(ctx, 0); err != nil {
			return err
		}
	}
	// The key index, BEFORE readiness rather than on the first change.
	//
	// Nothing built one until now: Snapshot deliberately does not (it stopped
	// writing a persisted index, and ensureIndex reads the key column back from
	// the base file instead), and a resume does not either. So the index was
	// built lazily, inside the first Apply — which put the whole cost behind a
	// probe that had already passed. Measured at 4M rows:
	//
	//	ready in 0.04s, RSS 25 MB       <- the read endpoint adds this Pod
	//	first change after restart: 2.3s, RSS peaked at 507 MB
	//	a second, identical write:  0.5s
	//
	// ~1.8s of stall on a Pod Kubernetes had already been told was fine, and a
	// memory high-water mark an operator sizing a limit at startup never sees.
	//
	// Paying for it here makes both honest, and costs a restarted Pod that same
	// time before it returns to service. That is the right side of the trade for
	// a sidecar behind a readiness probe: a slow Pod is a scheduling problem, a
	// Pod that lies is an outage. The cost is logged per table so that an
	// operator whose restart budget this breaks can see exactly what it was.
	built := make([]string, 0, len(tables))
	for q, t := range tables {
		if t.Halted() != "" {
			continue // out of service: nothing will look a key up in it
		}
		built = append(built, q)
	}
	if len(built) == 0 {
		// Every table that was not already halted halted during its snapshot.
		return errAllHalted(tables)
	}
	sort.Strings(built) // a stable order, so two restarts log comparably
	for _, q := range built {
		t0 := time.Now()
		keys, err := tables[q].BuildIndex()
		if err != nil {
			return fmt.Errorf("build index %s: %w", q, err)
		}
		log.Info("key index built", "table", q, "keys", keys,
			"seconds", time.Since(t0).Seconds())
	}

	lakeReconcile(tables)
	// Healthy in this process and handed to the lake: from here the node's
	// reports may be the lake's LSNs (extension.go, lsns).
	ext.vouch(tables)
	ext.markDirty()
	ext.reconcile(ctx, conn, tables)
	h.RecordBootstrapped()

	ext.attachStream(st)
	defer ext.attachStream(nil)
	return pump(ctx, log, o, h, conn, st, tables)
}

func pump(
	ctx context.Context, log *slog.Logger, o options, h *health.Health,
	conn *pgx.Conn, st *changestream.Streaming, tables map[string]*mirror.Table,
) error {
	// pending is the queue this loop owns. Transactions() DRAINS the stream's
	// buffer, so whatever a DDL barrier cuts off has to be held here — there is
	// nothing to re-read it from. Dropping it instead loses every change
	// committed after a schema change, in the one shape this project keeps
	// finding: row counts stay plausible and nothing errors.
	var pending []changestream.Transaction
	// The ticker is the FALLBACK. The loop is woken by the stream (wake.go):
	// it used to find a commit only when this fired, on average 100 ms late.
	ticker := time.NewTicker(pumpFallbackInterval)
	defer ticker.Stop()
	pacer := newApplyPacer(applyMaxRate, applyBurst, time.Now())
	ready := st.Ready()
	if !pumpEvents {
		ready = nil // QS_PUMP_EVENTS=off: the polling loop this replaced
	}

	// One connection for the role check, held for the life of the loop rather
	// than opened per tick. See roleWatch.
	role := &roleWatch{o: o}
	defer role.close(ctx)

	// And a guard on how much WAL this mirror's slot may pin. See slotguard.go:
	// a mirror that cannot keep up fills the PRIMARY's disk, which the
	// large-scale run demonstrated by doing it.
	guard := &slotGuard{slot: o.slot, conn: conn, last: time.Now()}
	warnedStuck := false

	// confirmedLSN is the newest position this loop may consider confirmed. It
	// starts at the highest applied_lsn + 1, which the resume check has shown
	// to be at or beyond the slot's confirmed_flush_lsn (resume.go), so an idle
	// position below it — the walsender re-decoding from restart_lsn after a
	// restart — is never confirmed backwards.
	var confirmedLSN uint64
	for _, t := range tables {
		if t.Halted() != "" {
			continue
		}
		if at := changestream.ParseLSN(t.State.AppliedLSN) + 1; at > confirmedLSN {
			confirmedLSN = at
		}
	}
	var lastIdleConfirm time.Time
	var appliedThrough uint64 // see extLink.pumpIdle
	// For the stuck-stream test below: the position at the previous slot
	// measurement, and how many measurements in a row found the slot far
	// behind without that position having moved.
	measuredAt, stalled := confirmedLSN, 0

	// replayLSN is the standby's replay position as of this tick (replay.go).
	// held says the last tick had transactions and none could be applied
	// because the standby had not replayed their commits yet.
	var replayLSN uint64
	held := false
	// A slot fault recorded by an earlier attempt (slotrecover.go) is over once
	// the stream has gone slotFaultDwell without an error. Not sooner: a decode
	// failure on old WAL arrives after the first reads, so an early "clear" would
	// flicker readiness back on for a slot that is still broken.
	faultClearAt := time.Now().Add(slotFaultDwell)

	for {
		// A backlog (what a DDL or size barrier cut off) is applied at once;
		// otherwise wait to be told there is something, or for the fallback.
		// A held backlog is different: nothing can be applied until the
		// standby replays, so poll that on a short timer rather than spin.
		var why wakeReason
		if held {
			why = wakeBacklog
			if err := pollReplay(ctx, ready); err != nil {
				return err
			}
		} else {
			var werr error
			why, werr = waitForWork(ctx, ready, ticker.C, len(pending) > 0, wakeCoalesce)
			if werr != nil {
				return werr
			}
		}
		pumpWakes.note(why)
		if why == wakeStream {
			if d := pacer.wait(time.Now()); d > 0 {
				pumpWakes.paced.Add(1)
				sleep(ctx, d)
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
		}

		tt := newTickTimer()

		// Tables halted since the last tick (the apply below, a schema change,
		// a background rewrite) are reported to readiness here, and stepped
		// over by every loop in this function from now on. The stream is still
		// read and still confirmed, so the slot advances past the halted
		// table's changes and pins no WAL for it: they are discarded, because
		// the only way back for that table is a snapshot anyway.
		if noteHalted(log, h, tables) == 0 {
			ext.observe(tables)
			return errAllHalted(tables)
		}
		// Cheap unless something changed: one comparison of the halted set.
		ext.reconcile(ctx, conn, tables)
		tt.done("extension")

		// A promotion of THIS node means we are now the primary and must stop.
		// Checking here rather than only in the supervisor keeps the window
		// small: a mirror that keeps streaming after its node is promoted is
		// reading its own writes.
		// The same query gives the replay position the gate below needs. A
		// failed read keeps the last one: replay only moves forward, so an
		// older value is conservative, and a node that cannot be asked gets no
		// new commit past what it last showed.
		if inRecovery, replayNow, err := role.state(ctx); err == nil {
			if !inRecovery {
				return fmt.Errorf("this node was promoted; handing back to the supervisor")
			}
			replayLSN = replayNow
			ext.setReplay(replayLSN, gateOnReplay)
		}
		tt.done("is_primary")

		// BACKPRESSURE. Do not take from the stream when there is already
		// more waiting here than a tick will apply.
		//
		// Capping what a tick APPLIES without capping what is READ does not
		// slow the backlog down — it moves it from PostgreSQL's WAL, where it
		// costs disk, into this process's heap, where it costs RSS. The
		// large-scale run measured the result: 2.4 GB resident for a mirror
		// holding a 139 MB table, 125 bytes per live row, and a qs-verify
		// OOM-killed beside it.
		//
		// This check is only half of the bound, and for a while it was the
		// only half: skipping Transactions() left the stream's receiver
		// reading the socket into its own uncapped buffer, so the backlog
		// accumulated one layer down instead (47 MB to 1.27 GB of heap in
		// seven seconds). The other half is in changestream.Streaming: at
		// maxStreamBufferedChanges it stops reading the socket, while still
		// sending status updates so the walsender does not time it out, and
		// TCP flow control holds the rest in WAL. Together: at most
		// maxPendingChanges + 2 x maxStreamBufferedChanges row-changes in
		// memory, plus one transaction — pgoutput proto v1 delivers a
		// transaction whole however large it is.
		//
		// Nothing is lost by not taking: the slot holds what is not read, and
		// the slot guard already bounds how much WAL that may be.
		queued := 0
		for _, t := range pending {
			queued += t.Len()
		}
		ext.pumpBusy() // whatever Transactions() hands out is not applied yet
		if queued < maxPendingChanges {
			fresh, err := st.Transactions(ctx)
			if err != nil {
				return err
			}
			pending = append(pending, fresh...)
			if !faultClearAt.IsZero() && time.Now().After(faultClearAt) {
				h.SetSlotFault("")
				faultClearAt = time.Time{}
			}
		}
		tt.done("read_stream")
		// The depth the tick is about to hold: what it carried plus what it
		// just took. Recorded after the read, so the gauge is the queue and
		// not only the carry-over.
		depth := 0
		for _, t := range pending {
			depth += t.Len()
		}
		pumpWakes.notePending(depth)

		// THE REPLAY GATE (replaygate.go). Only the prefix whose commits the
		// standby has replayed may be applied. Everything else stays in pending,
		// unconfirmed, and the stream keeps being read up to the same bounds
		// as before, so a held backlog costs what a backlog always cost.
		applyable := len(pending)
		if gateOnReplay {
			applyable = gatedPrefix(pending, replayLSN)
		}
		if applyable == 0 && len(pending) > 0 {
			// Held. Say what we are waiting for, and do not look like a stall:
			// no caught-up report (the lag must keep showing), no confirm, no
			// idle advance. Maintenance still runs, so a rewrite that finished
			// is still swapped in while replay is paused.
			need := changestream.ParseLSN(pending[0].NextLSN)
			h.RecordReplayHold(lsnString(replayLSN), lsnString(need), len(pending))
			if !held {
				log.Info("holding back commits until the local standby replays them",
					"replay_lsn", lsnString(replayLSN), "commit_end_lsn", lsnString(need),
					"held_transactions", len(pending))
			}
			held = true
			maintain(log, tables, tt)
			lakeRewrites(log, tables)
			tt.report(log)
			continue
		}
		if held {
			held = false
			h.ClearReplayHold()
			log.Info("local standby replayed the held commits; applying them",
				"replay_lsn", lsnString(replayLSN), "held_transactions", len(pending))
		}
		if len(pending) == 0 {
			// Idle is not stale. An unchanging source is perfectly fresh, and
			// conflating the two reports a quiet database as broken.
			//
			// But "the stream handed me nothing" has TWO causes and this branch
			// used to assume the harmless one. The other is a stream that has
			// stopped delivering, and the mirror cannot tell them apart from
			// the inside — so it reported `ready: true, lag 0.0s` for three
			// minutes while receiving nothing and sitting 24 MB behind, with a
			// walsender wedged in `catchup` because synchronized_standby_slots
			// named a slot that no longer existed (docs/15's trap, arriving on
			// a primary rather than after a promotion).
			//
			// The slot itself distinguishes them. An idle source retains almost
			// nothing; a stuck stream retains more with every commit. So the
			// question the guard already asks every interval answers this one
			// too: silence plus a growing slot is not idleness.
			//
			// IDLE ADVANCE. Before asking, move the slot past WAL that was not
			// for this mirror. The source being quiet FOR US is not the source
			// being quiet: other tables, vacuum and other databases write WAL
			// the walsender decodes and sends nothing for, and a confirmation
			// only ever followed a transaction. So a caught-up mirror's slot
			// stood still, pinned all of it, read as "stuck" below, and at
			// QS_MAX_SLOT_WAL_BYTES the guard dropped the slot of a mirror
			// that was missing nothing — with /readyz at 200 throughout.
			//
			// IdleLSN is a position P such that every transaction committing
			// below P has already been handed to this loop, and `pending` is
			// empty, so every one of them is applied. That makes P confirmable.
			//
			// The values, and why these two:
			//
			//	applied_lsn  <-  P-1     written first, fsynced, on EVERY table
			//	confirm      <-  P       only after that
			//
			// which is the pump's own convention (applied = commit, confirm =
			// commit+1) with P-1 standing where the commit LSN stands. Both
			// readers of applied_lsn stay exact:
			//
			//   - planResume re-snapshots when confirmed > applied+1. Here
			//     confirmed == applied+1, and applied is durable before the
			//     confirmation is even queued, so a crash between the two
			//     leaves the slot BEHIND the mirror, which is the replayable
			//     direction.
			//   - Table.Apply skips commit LSN < applied_lsn, i.e. < P-1. Every
			//     transaction not yet handed out commits at or above P, so the
			//     floor cannot touch it; and PostgreSQL skips only commits
			//     starting below the confirmed P, so it is still sent. A
			//     transaction open across this advance commits later, above P,
			//     and restart_lsn — which the server holds at the oldest
			//     transaction still in progress regardless of what is
			//     confirmed — keeps its WAL.
			//
			// It goes through Apply with a transaction that changes nothing
			// rather than a new way to write applied_lsn: that is the code path
			// that already owns the floor and the fsync. A table whose floor is
			// above P-1 (re-snapshotted at a later point) ignores it.
			//
			// Rate-limited because each advance is a state.json fsync per
			// table, and a keepalive can arrive for every few bytes of WAL.
			p := idleTarget(st.IdleLSN(), replayLSN, gateOnReplay)
			if p > confirmedLSN && time.Since(lastIdleConfirm) >= idleConfirmInterval {
				marker := changestream.Transaction{
					CommitLSN: pglogrepl.LSN(p - 1).String(),
					NextLSN:   pglogrepl.LSN(p).String(),
				}
				for _, t := range tables {
					if t.Halted() != "" {
						continue
					}
					stats, err := t.Apply([]changestream.Transaction{marker})
					if err != nil {
						return fmt.Errorf("idle advance: %w", err)
					}
					tt.applied(stats.Phases)
				}
				if err := st.Confirm(ctx, marker.NextLSN); err != nil {
					return fmt.Errorf("idle confirm: %w", err)
				}
				log.Debug("confirmed WAL that held nothing for this mirror",
					"slot", o.slot, "from", pglogrepl.LSN(confirmedLSN).String(),
					"to", marker.NextLSN)
				confirmedLSN, lastIdleConfirm = p, time.Now()
				tt.done("idle_confirm")
			}

			retained, unconfirmed, gerr := guard.check(ctx, log)
			if gerr != nil {
				return gerr
			}
			if retained >= 0 {
				h.RecordSlotRetention(retained)
			}
			// What "stuck" has to mean now that an idle mirror confirms. A slot
			// far behind is no longer evidence by itself: one burst of
			// unrelated WAL puts it a segment behind until the next idle
			// advance lands. The evidence is that it is far behind AND the
			// position this loop holds has not moved since the previous
			// measurement AND the stream is not offering one to move to — for
			// a whole interval, twice, so a burst that arrives just before a
			// measurement is not a fault. And the verdict stands until the next
			// measurement: it used to be recomputed on every tick from "no
			// measurement this tick", which cleared it 200 ms after it was
			// reached, so readiness never did fail.
			if unconfirmed >= 0 {
				if unconfirmed >= stuckSlotBytes && confirmedLSN == measuredAt && st.IdleLSN() <= confirmedLSN {
					stalled++
				} else {
					stalled = 0
				}
				measuredAt = confirmedLSN
			}
			// UNCONFIRMED, not retained. See slotguard.go: retention is what the
			// slot costs the primary in disk; confirmation is how far behind
			// this mirror actually is. Using the first gave a mirror that was
			// 103 bytes behind a "your stream is stuck" warning at 537 MB.
			if stalled >= 2 {
				// Deliberately NOT RecordCaughtUp: lag_seconds keeps growing
				// from the last real progress, so readiness fails once the SLO
				// is exceeded and this node leaves the read endpoint. Serving
				// stale rows behind a green light is the failure this whole
				// project is arranged against.
				if !warnedStuck {
					warnedStuck = true
					log.Warn("the stream is delivering nothing while this mirror's "+
						"slot keeps growing, so this is NOT an idle source: readiness "+
						"will fail once the freshness SLO is exceeded",
						"slot", o.slot, "unconfirmed_bytes", unconfirmed,
						"retained_bytes", retained,
						"check", "does synchronized_standby_slots name a slot that "+
							"exists? A missing one makes logical decoding wait forever "+
							"with no error to any client (docs/15)")
				}
			} else {
				warnedStuck = false
				// Caught up, as far as this process can see: what has been applied
				// and what the stream has said it has decoded (IdleLSN is valid
				// here: nothing is pending, so nothing it could be below is unapplied).
				// Dated against the head read now. This replaces RecordCaughtUp, which
				// read a mirror as stale whenever a commit had arrived since the last
				// empty poll, and as fresh from process start.
				var headLSN string
				_ = conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&headLSN)
				done := max(appliedThrough, st.IdleLSN())
				h.RecordProgress(done, changestream.ParseLSN(headLSN), time.Now())
			}
			// Maintenance runs on idle ticks too. It used to run only below, on
			// a tick that had applied something, which got the timing exactly
			// backwards: a mirror that stopped receiving writes also stopped
			// asking whether to compact, and stopped SWAPPING IN a rewrite that
			// had already finished. So a burst that ended mid-rewrite left the
			// new base file written and unused, and a burst that ended just
			// short of the churn threshold left the base under a deletion
			// vector — count(*) at 332 ms instead of 3 on a 10M-row table —
			// until the next write, however long that took to arrive. Idle is
			// when a rewrite is cheapest and when its result lasts longest.
			maintain(log, tables, tt)
			lakeRewrites(log, tables)
			ext.pumpIdle(appliedThrough) // nothing handed out is unapplied
			tt.report(log)
			continue
		}
		// txns is what the replay gate lets through; the rest of pending stays
		// queued behind it, in order, and is cut below only when it is applied.
		txns := pending[:applyable]

		// A DDL transaction is a barrier: apply up to and including it, then
		// re-read the catalog before anything after it is applied. Noticing the
		// barrier without stopping writes post-DDL rows with the pre-DDL column
		// list, which drops the new column while row counts still match.
		cut := -1
		for i, t := range txns {
			// Touches, not a walk over t.Changes: a spooled transaction has
			// none in memory, and a DDL inside one is still a barrier.
			if t.Touches(ddl.LogTable) {
				cut = i
				break
			}
		}
		head := txns
		if cut >= 0 {
			head = txns[:cut+1]
		}
		// And a SIZE barrier, for the same reason the DDL one exists: whatever
		// is not applied this tick is held in `pending` and applied on the next.
		//
		// Without it a tick applies whatever the stream handed over, and during
		// catch-up that grows without limit — measured at 849ms, 2452ms,
		// 5706ms, 9332ms, 15528ms on five consecutive ticks of the narrow
		// shape, each one bigger because the backlog outran the drain. A tick
		// that takes fifteen seconds is fifteen seconds in which nothing else
		// in this loop runs: no confirm, no freshness update, no compaction
		// swap. It is the largest stall in the system and it was invisible
		// until the phases were timed, because the latency samples are taken
		// after the drain and never saw it.
		//
		// Capping costs no throughput. The ticker already fires again in a
		// millisecond whenever `pending` is non-empty, so the same work is done
		// in more, smaller ticks — which is the entire point.
		head = capBatch(head)
		// head is a prefix of txns, which is a prefix of pending: everything
		// after it, held ones included, stays queued in order.
		pending = append([]changestream.Transaction(nil), pending[len(head):]...)

		for q, t := range tables {
			if t.Halted() != "" {
				continue
			}
			stats, err := t.Apply(head)
			// What this table's mirror now holds of head (extension.go lastChanges): the
			// bound a report of this table carries. Before anything is confirmed or the
			// applied position moves past head.
			ext.appliedTo(t.Qualified, head)
			if err != nil {
				// Either this table cannot continue — it is halted, durably,
				// and the others apply this same batch — or the process cannot.
				// classifyTableError (halt.go) is where that is decided.
				if herr := haltOrFail(log, h, q, t, err); herr != nil {
					return fmt.Errorf("apply: %w", herr)
				}
			}
			tt.applied(stats.Phases)
		}
		pacer.spend(time.Now())
		ext.observe(tables) // a table that just halted is reported unreadable at once
		if noteHalted(log, h, tables) == 0 {
			// Not confirmed: with no table left the slot is about to be dropped.
			return errAllHalted(tables)
		}
		tt.done("apply")
		// CONFIRM INVARIANT. The server is told a position P is consumed only
		// when every transaction committing below P is durable in every table
		// that is not halted:
		//   - head is applied to every non-halted table before this line; each
		//     Apply writes and fsyncs its manifest (or, for a table the batch
		//     did not touch, records it in watermark.json at the next step);
		//   - Confirm runs changestream.BeforeConfirm first, which makes the
		//     root watermark durable (mirror.SyncWatermarks), then records P;
		//   - what is NOT confirmed: transactions held by the replay gate
		//     (pending, in memory; the slot keeps them and a restart resends
		//     them), transactions still being received or spooled (spool files
		//     are never confirmed past and are deleted at start), and any
		//     transaction after head.
		//   - the idle advance confirms only when pending is empty, and only
		//     to idleTarget, which is at most replay+1 under the gate.
		// Checked by mirror.TestConfirmNeverPassesWhatIsNotDurable, which kills
		// the model at every step and reads the durable state from disk.
		// Note for mirror_status readers: its applied_lsn is the publisher's
		// last PUBLISHED position (extension.go lsns), which trails durable
		// applies, so it may sit below the slot without anything being lost.
		last := head[len(head)-1]
		if err := st.Confirm(ctx, last.NextLSN); err != nil {
			return fmt.Errorf("confirm: %w", err)
		}
		tt.done("confirm")
		if at := changestream.ParseLSN(last.NextLSN); at > confirmedLSN {
			confirmedLSN = at
		}
		// Not confirmedLSN: that starts from the furthest table's manifest,
		// and after a resume the other tables are behind it until the stream
		// has been replayed to them. This counts only what THIS stream applied.
		if at := changestream.ParseLSN(last.NextLSN); at > appliedThrough {
			appliedThrough = at
		}
		// The reporter's position moves with every prefix applied, not only when
		// nothing is pending (extLink.applyThrough): a table none of whose
		// changes lie below it is current as of it.
		ext.applyThrough(appliedThrough)
		// Tell the reporter NOW that everything handed out is applied, rather
		// than at the end of the tick: what follows is bookkeeping and
		// maintenance (a delta merge alone was measured at 250-340 ms on this
		// goroutine), and none of it changes what a reader may be told. Not
		// at a DDL barrier: there the schema is re-read first, below.
		reportedEarly := false
		if len(pending) == 0 && cut < 0 {
			ext.pumpIdle(appliedThrough)
			reportedEarly = true
		}
		tt.done("report_early")

		var headLSN string
		_ = conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&headLSN)
		tt.done("head_lsn")

		if retained, _, err := guard.check(ctx, log); err != nil {
			return err
		} else if retained >= 0 {
			h.RecordSlotRetention(retained)
		}
		tt.done("slot_guard")
		backlog := 0
		for _, t := range tables {
			if t.Halted() != "" {
				continue
			}
			backlog += t.CompactionBacklog()
		}
		h.RecordApply(last.CommitLSN, headLSN, backlog)
		// Everything through appliedThrough is applied, and the head was read
		// after it: the lag is dated against that (health/progress.go).
		h.RecordProgress(appliedThrough, changestream.ParseLSN(headLSN), time.Now())

		if cut >= 0 {
			// An unsupported change halts its table inside evolve and is not
			// an error; what comes back here is the catalog being unreadable
			// or a manifest that could not be written.
			if err := evolve(ctx, log, h, conn, tables); err != nil {
				// A replaced relation takes its table out of service now, not at
				// the restart: the next attempt re-snapshots it (resume.go). Until
				// then the reporter may not vouch for it (awaitRebuild).
				var rr *relationReplaced
				if errors.As(err, &rr) {
					for _, r := range rr.plan {
						log.Error("source relation replaced; taking the table out of service until it is re-snapshotted",
							"table", r.Table, "why", r.Reason)
						h.SetHalted(r.Table, "waiting for a re-snapshot: "+r.Reason)
						ext.awaitRebuild(r.Table, true)
					}
				}
				return err
			}
			if noteHalted(log, h, tables) == 0 {
				return errAllHalted(tables)
			}
			// The heap's columns changed: the mirror relation is made again.
			ext.markDirty()
			ext.reconcile(ctx, conn, tables)
			tt.done("evolve")
		}

		maintain(log, tables, tt)
		lakeRewrites(log, tables)
		tt.report(log)

		// Whatever the barrier cut off is held in `pending` and applied on the
		// next tick, against the schema we just re-read.
		if len(pending) == 0 && !reportedEarly {
			ext.pumpIdle(appliedThrough) // everything handed out has been applied
		}
	}
}

// maintain is the part of a tick that is about the mirror's files rather than
// the stream: swap in a rewrite that has finished, start one that is due, merge
// deltas that have piled up. It runs on EVERY tick, whether or not the tick
// applied anything — see the idle branch of pump for what happened when it did
// not.
//
// That is affordable because none of the questions it asks costs anything when
// the answer is no: CompactReason is counters and a clock, and ShouldMergeDeltas
// is a length.
func maintain(log *slog.Logger, tables map[string]*mirror.Table, tt *tickTimer) {
	// Compaction is triggered by how much has CHANGED, not by how many
	// batches have gone by. It rewrites every live row, so a batch-count
	// trigger makes the cost scale with the table while the trigger scales
	// with traffic — measured at 5M rows as a 30x throughput collapse and a
	// multi-gigabyte RSS spike (docs/18).
	for q, t := range tables {
		if t.Halted() != "" {
			continue
		}
		// A finished rewrite is swapped in here, on this goroutine, which is
		// what lets the swap decide liveness against the current index with
		// no locking.
		if t.Compacting() {
			if n, err := t.FinishCompaction(); err != nil {
				log.Warn("compaction failed", "table", q, "err", err)
				// Or the trigger that started it starts it again on the next
				// tick, and now every tick is one.
				t.CompactionFailed()
			} else if n > 0 {
				log.Info("compacted", "table", q, "rows", n,
					"seconds", t.LastRewrite().Seconds())
			}
			// The rewrite itself is asynchronous; THIS is the part that is
			// not. The swap walks the rewritten file deciding liveness
			// against the current index, so it is O(rows in the file) on
			// the apply goroutine, and on a shape with a large base and
			// small deltas it is the only candidate for a tail.
			tt.done("finish_compaction")
		}
		reason := t.CompactReason()
		switch {
		case t.Compacting() && t.ShouldMergeDeltas():
			// Merging is allowed DURING a rewrite, over the deltas the
			// rewrite is not reading. Blocking it let the file count grow
			// unchecked behind a rewrite that heavy churn had already made
			// stale (docs/19).
			n, err := t.MergeDeltas()
			if err != nil {
				log.Warn("delta merge failed", "table", q, "err", err)
			} else if n > 0 {
				log.Info("merged deltas during compaction", "table", q, "rows", n)
			}
			tt.done("merge_during_compaction")

		case t.Compacting():
			// a rewrite is in flight and the file count is fine

		case reason != "":
			// Enough of the TABLE has changed to justify rewriting the base,
			// or it has gone quiet with a deletion vector still on it.
			// This runs in the BACKGROUND: doing it inline is what put p99
			// commit-to-visible at 24.6s against a p50 of 206ms (docs/19).
			//
			// `reason` names WHICH trigger pulled — churn, dead-fraction or
			// idle (mirror.CompactReason says what each is for).
			// Without it, an A/B of the dead-fraction trigger came back with
			// identical compaction counts in both arms and no way to tell
			// "the knob costs nothing" from "the knob never fired".
			if c := t.BeginCompaction(); c != nil {
				log.Info("compaction started", "table", q, "why", reason,
					"base_rows", t.State.BaseRows, "delta_rows", t.State.DeltaRows)
				if reason == mirror.JoinBackfillReason {
					done, total, _ := t.BackfillProgress()
					log.Info("join domain backfill started", "table", q,
						"join_backfill", fmt.Sprintf("%d of %d files", done, total))
				}
			}
			tt.done("begin_compaction")

		case t.ShouldMergeDeltas():
			// too many files to read through, but not enough churn to pay
			// for a base rewrite — merge the deltas instead, which costs
			// only what the deltas hold
			t0 := time.Now()
			n, err := t.MergeDeltas()
			if err != nil {
				log.Warn("delta merge failed", "table", q, "err", err)
				continue
			}
			log.Info("merged deltas", "table", q, "rows", n,
				"seconds", time.Since(t0).Seconds())
			tt.done("merge_deltas")
		}
	}
}

// evolve re-reads the catalog after a DDL barrier. Per docs/06: changes we can
// apply faithfully are applied; anything else stops mirroring that table loudly
// rather than writing values into the wrong columns.
func evolve(
	ctx context.Context, log *slog.Logger, h *health.Health,
	conn *pgx.Conn, tables map[string]*mirror.Table,
) error {
	// Identity first, for every table, before any is changed: a barrier that
	// is the CREATE of a table dropped and created again has the same columns
	// and key, so the column diff below cannot see it (planIdentity).
	recorded := make(map[string]uint32, len(tables))
	current := make(map[string]uint32, len(tables))
	for qualified, t := range tables {
		if t.Halted() != "" {
			continue
		}
		rel, err := mirror.RelationOID(ctx, conn, qualified)
		if err != nil {
			return err
		}
		current[qualified] = rel
		recorded[qualified] = t.State.Relation
	}
	if plan := planIdentity(recorded, current); len(plan) > 0 {
		return &relationReplaced{plan: plan}
	}
	for qualified, t := range tables {
		if t.Halted() != "" {
			continue
		}
		schema, name, _ := strings.Cut(qualified, ".")
		// A changed primary key or replica identity is not a column change, so
		// the column diff below cannot see it. It halts the table (keychange.go).
		keys, err := ddl.PrimaryKeyColumns(ctx, conn, schema, name)
		if errors.Is(err, ddl.ErrNoPrimaryKey) {
			keys = nil
		} else if err != nil {
			return err
		}
		replKind, replCols, err := ddl.ReplicaIdentity(ctx, conn, schema, name)
		if err != nil {
			return err
		}
		if reason := t.KeyFault(keys, replKind, replCols); reason != "" {
			if err := t.Halt(reason); err != nil {
				return err
			}
			recordHalt(log, h, qualified, t)
			continue
		}
		live, liveOrder, err := ddl.LiveColumns(ctx, conn, schema, name)
		if err != nil {
			return err
		}
		d := ddl.Compare(t.Columns, live)
		if d.Empty() {
			continue
		}
		if !d.Safe() {
			// Durable, like the rewrite case below. It used to be an error
			// only, so the restart that followed re-read the catalog, took the
			// new schema as though it had always been there, and resumed.
			if err := t.Halt(fmt.Sprintf("halting %s: unsupported schema change (%s); "+
				"the mirror must be rebuilt", qualified, d)); err != nil {
				return err
			}
			recordHalt(log, h, qualified, t)
			continue
		}

		// An added column may already hold values in rows the change stream will
		// never mention. ADD COLUMN ... DEFAULT writes no row-level WAL at all.
		added := make([]string, 0, len(d.Added))
		for name := range d.Added {
			added = append(added, name)
		}
		bf, err := ddl.InspectBackfill(ctx, conn, schema, name, added)
		if err != nil {
			return err
		}
		if len(bf.Rewritten) > 0 {
			reason := fmt.Sprintf(
				"column(s) %s were backfilled by a table rewrite; their values never "+
					"appear in the change stream", strings.Join(bf.Rewritten, ", "))
			// A stored generated column is the rewrite a rebuild does not cure:
			// say that now rather than after the operator has tried one.
			if gen, err := generatedColumns(ctx, conn, schema, name); err != nil {
				return err
			} else if len(gen) > 0 {
				reason = generatedHaltReason(qualified, gen)
			}
			if err := t.Halt(reason); err != nil {
				return err
			}
			// A volatile default or a stored generated column rewrote the heap:
			// every pre-existing row got its own value and none of it reached
			// the change stream. Serving NULL there would be silent corruption,
			// so this table stops and says why; the others carry on. Recovery
			// is an operator-ordered rebuild of this table (halt.go).
			recordHalt(log, h, qualified, t)
			continue
		}
		// A rewrite in flight is reading this table's column list on another
		// goroutine. Rather than lock the schema for the length of a rewrite,
		// throw the rewrite away — it is recomputable, and the next one starts
		// from the evolved schema.
		t.AbortCompaction()
		if err := t.Evolve(live, liveOrder, bf.MissingVals); err != nil {
			return err
		}
		log.Info("schema evolved at a DDL barrier", "table", qualified,
			"change", d.String(), "backfilled", bf.MissingVals)
	}
	return nil
}

func ensurePublication(ctx context.Context, conn *pgx.Conn, name string, tables []string) error {
	var exists bool
	if err := conn.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname=$1)", name).Scan(&exists); err != nil {
		return err
	}
	quoted := make([]string, 0, len(tables))
	for _, t := range tables {
		schema, tbl, ok := strings.Cut(t, ".")
		if !ok {
			return fmt.Errorf("table %q is not schema.table", t)
		}
		quoted = append(quoted, pgx.Identifier{schema, tbl}.Sanitize())
	}
	if !exists {
		_, err := conn.Exec(ctx, fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s",
			pgx.Identifier{name}.Sanitize(), strings.Join(quoted, ", ")))
		return err
	}
	// SET TABLE is idempotent and converges the publication on the configured
	// list, so adding a table to `tables:` takes effect without an operator
	// having to touch the database.
	_, err := conn.Exec(ctx, fmt.Sprintf("ALTER PUBLICATION %s SET TABLE %s",
		pgx.Identifier{name}.Sanitize(), strings.Join(quoted, ", ")))
	return err
}
