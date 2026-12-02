/*
 * pg_quicksilver: routes read queries between heap tables and their columnar
 * mirrors, inside PostgreSQL, fail-closed.
 *
 * The heap is always correct. A statement is answered from the mirror only
 * when every construct in its typed query tree is on a verified allowlist,
 * every relation it reads has a usable, fresh mirror, the heap plan is
 * expensive enough to be worth it, and pg_duckdb accepts it and returns the
 * heap's column types. Anything else stays on the heap.
 *
 * The design and its measurements are in docs/40-the-router-moves-inside.md.
 *
 * Copyright (c) the pg_quicksilver authors. Released under the PostgreSQL License.
 */
#include "postgres.h"

#include <float.h>
#include <limits.h>
#include <math.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __GLIBC__
#include <malloc.h>
#endif

#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/relation.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "catalog/catalog.h"
#include "catalog/namespace.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_class.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_extension.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "catalog/dependency.h"
#include "commands/dbcommands.h"
#include "commands/explain.h"
#include "commands/extension.h"
#include "commands/trigger.h"
#include "executor/executor.h"
#include "funcapi.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/queryjumble.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parse_func.h"
#include "parser/parse_oper.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "storage/condition_variable.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "port/atomics.h"
#include "tcop/cmdtag.h"
#include "tcop/pquery.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/date.h"
#include "utils/array.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/tuplestore.h"
#include "utils/inval.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/pg_locale.h"
#include "utils/pg_lsn.h"
#include "utils/portal.h"
#include "utils/wait_event.h"
#include "utils/plancache.h"
#include "utils/regproc.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timeout.h"
#include "utils/timestamp.h"

PG_MODULE_MAGIC;

#define QS_SCHEMA			"quicksilver"
#define QS_EXTENSION		"pg_quicksilver"
/*
 * The version of the SQL objects this library expects (pg_quicksilver.control's default_version).
 * A database whose extension is another version runs with what that version has: the allowlist
 * rows and objects this library's release added are missing there, so the constructs they admit stay
 * on the heap. qs_check_sql_version says so; ALTER EXTENSION pg_quicksilver UPDATE brings it here.
 */
#define QS_SQL_VERSION		"0.2"
#define QS_SCAN_NAME		"QuicksilverRoute"
#define QS_DUCKDB_SCAN_NAME	"DuckDBScan"
#define QS_GENERIC_PENALTY	1.0e10
/*
 * A decision's detail, and the reason it is built into. 200 bytes cut a stale
 * mirror's message (relation name, two LSNs, a byte count and the max_lag
 * sentence) in the middle of a word, and where it was cut moved with the digit
 * counts of the LSNs, so the same decision printed differently from run to run.
 */
#define QS_DETAIL_LEN		512

/* what a decision depends on in the session TimeZone (custom_private: the eighth element) */
#define QS_ZONE_USED	1
#define QS_ZONE_HOUR	2
/* the statement casts a date to timestamptz (timestamptz(date)): the "timezone_date" table admits the zone */
#define QS_ZONE_CAST	4
/* The role the mirror side runs as; created by pg_quicksilver--0.2.sql (docs/40, "Ordinary roles") */
#define QS_MIRROR_ROLE		"quicksilver_mirror_reader"

/* ---------------------------------------------------------------- GUCs */

typedef enum
{
	QS_ROUTE_OFF,
	QS_ROUTE_SHADOW,
	QS_ROUTE_AUTO,
	QS_ROUTE_HEAP,
	QS_ROUTE_MIRROR,
} QsRouteMode;

static const struct config_enum_entry qs_route_options[] = {
	{"off", QS_ROUTE_OFF, false},
	{"shadow", QS_ROUTE_SHADOW, false},
	{"auto", QS_ROUTE_AUTO, false},
	{"heap", QS_ROUTE_HEAP, false},
	{"mirror", QS_ROUTE_MIRROR, false},
	{NULL, 0, false}
};

static int	qs_route = QS_ROUTE_OFF;
static double qs_min_cost = 10000.0;
static double qs_min_rows = 50000.0;
static int	qs_max_lag_kb = 0;
static int	qs_fresh_wait_ms = 0;
static char *qs_min_applied_lsn_str = NULL;
static XLogRecPtr qs_min_applied_lsn = InvalidXLogRecPtr;
static bool qs_allow_unsafe = false;
/*
 * quicksilver.route_in_transaction: off never routes inside a transaction
 * block. safe (the default) and on route there when the statement's state
 * allows it, which is one test: READ COMMITTED, no transaction id yet (nothing
 * written), no subtransaction open (qs_state_blocks). on keeps its name and
 * its meaning; it is not superuser-only.
 */
typedef enum
{
	QS_XACT_OFF,
	QS_XACT_SAFE,
	QS_XACT_ON,
} QsRouteInXact;

static const struct config_enum_entry qs_route_in_xact_options[] = {
	{"off", QS_XACT_OFF, false},
	{"safe", QS_XACT_SAFE, false},
	{"on", QS_XACT_ON, false},
	{NULL, 0, false}
};

static int	qs_route_in_xact = QS_XACT_SAFE;
static int	qs_wait_max_ms = 500;
static double qs_wait_fraction = 0.1;
static double qs_ms_per_cost_unit = 0.005;
static bool qs_prefer_custom = true;
static bool qs_fallback = true;
static bool qs_log_decisions = false;
static bool qs_tolerate_lost_errors = false;
static int	qs_negative_ttl = 60;
static int	qs_stats_max = 2000;
/* Defaults of quicksilver.recycle_after_statements / quicksilver.recycle_above_mb (see qs_duck_count) */
#define RECYCLE_AFTER_DEFAULT	5000
#define RECYCLE_ABOVE_MB_DEFAULT	5
/* DuckDB statements between two readings of the backend's memory (qs_duck_count) */
#define QS_RECYCLE_PROBE_EVERY	64
/* DuckDB statements an instance runs before its memory is taken as the baseline (qs_duck_count) */
#define QS_RECYCLE_WARMUP	1000
static int	qs_recycle_after = RECYCLE_AFTER_DEFAULT;	/* quicksilver.recycle_after_statements */
static int	qs_recycle_above_mb = RECYCLE_ABOVE_MB_DEFAULT;	/* quicksilver.recycle_above_mb */

/* ---------------------------------------------------------------- reasons */

typedef enum
{
	QR_ROUTED,
	QR_SHADOW,
	QR_MODE_HEAP,
	QR_NOT_PLAIN_SELECT,
	QR_NESTED,
	QR_XACT_BLOCK,
	QR_ISOLATION,
	QR_CURSOR,
	QR_NOT_MIRRORED,
	QR_CHEAP,
	QR_UNSAFE,
	QR_GENERIC_PLAN,
	QR_STALE,
	QR_NO_PRIVILEGE,
	QR_MIRROR_PLAN_FAILED,
	QR_OUTPUT_MISMATCH,
	QR_REGISTRY_CHANGED,
	QR_FALLBACK,
	QR_UNCONFINED,
	QR_LAKE_NOT_ATTACHED,
	QR_JOIN_INCOMPLETE,
	QR_TIMEZONE,
	QR_NOT_STANDBY,
	QR_FOLDED_TIME,
	QR_NREASONS
} QsReason;

static const char *const qs_reason_names[QR_NREASONS] = {
	"routed",
	"shadow: would route",
	"quicksilver.route = heap",
	"not a plain SELECT",
	"inside a function or nested statement",
	"inside a transaction block",
	"transaction isolation is not READ COMMITTED",
	"scrollable cursor",
	"reads a relation with no usable mirror",
	"cheap on the heap",
	"construct not on the allowlist",
	"generic plan: parameter values unknown",
	"mirror is not fresh enough",
	"no privilege on the heap table",
	"the mirror could not plan it",
	"the mirror returns a different column type",
	"registry changed while planning",
	"mirror failed at execution; answered from the heap",
	"the role is not a superuser (see docs/40)",
	"lake is not attached on this node (see the detail)",
	"a join domain column is not complete on this node",
	"the session time zone is not proven for this statement",
	"this node is not a standby: its mirror is no longer fed",
	"a time value folded at plan time was made in another transaction or time zone",
};

/* ---------------------------------------------------------------- shared memory */

typedef struct QsStatKey
{
	Oid			dbid;
	uint64		queryid;
} QsStatKey;

typedef struct QsStatEntry
{
	QsStatKey	key;
	pg_atomic_uint64 n_mirror;
	pg_atomic_uint64 n_heap;
	pg_atomic_uint64 n_fallback;
	int32		last_reason;
	bool		last_mirror;
	char		last_detail[QS_DETAIL_LEN];
} QsStatEntry;

typedef struct QsLsnKey
{
	Oid			dbid;
	Oid			relid;
} QsLsnKey;

typedef struct QsLsnEntry
{
	QsLsnKey	key;
	XLogRecPtr	lsn;
	/*
	 * The last commit that changed this table's mirror, at or before lsn: the mirror
	 * holds the table as of lsn, and no change to the table lies in (last, lsn]
	 * (quicksilver.report_applied_lsn's third argument, docs/40 "Starting" and
	 * qs_fresh_at). Invalid when the report did not say (the two-argument form), in
	 * which case the mirror vouches for exactly lsn.
	 */
	XLogRecPtr	last;
	TimestampTz at;
	/*
	 * The role and timeline the node had when this LSN was reported. A report
	 * vouches for a mirror only for that role and timeline (qs_report_vouches):
	 * a standby's report says nothing once the node is promoted, whatever
	 * quicksilver.max_lag says, and a primary's report says nothing once the
	 * node is a standby again.
	 */
	bool		in_recovery;
	TimeLineID	tli;
	/*
	 * The sidecar has started (or started an attempt) and will report for this
	 * table, but has not yet: quicksilver.report_starting. Its LSN is invalid.
	 * `at` is when the mark was set, and the mark is good only for
	 * QS_STARTING_WINDOW_MS after that (qs_starting_now). The sidecar does not
	 * renew a table it has not vouched for yet, so that window counts from the
	 * start. It renews a table whose report is pending on replay, while it says so.
	 */
	bool		starting;
} QsLsnEntry;

/*
 * How long after a sidecar's start a mark of "starting" is a promise that a report
 * is coming (qs_applied_at). Past it the mark is a plain 0/0: a sidecar killed while it
 * was starting must not make statements wait for it. The statement's own budget
 * (quicksilver.freshness_wait and friends) still caps every wait.
 */
#define QS_STARTING_WINDOW_MS 30000

/*
 * The timeline this node is on now: the replay timeline while it is a standby
 * (shared state, so a session that was opened before a promotion sees the same
 * answer as a new one), the insertion timeline otherwise.
 */
static TimeLineID
qs_node_tli(void)
{
	TimeLineID	tli = 0;

	if (RecoveryInProgress())
		(void) GetXLogReplayRecPtr(&tli);
	else
		tli = GetWALInsertionTimeLineIfSet();
	return tli;
}

/*
 * Whether a report still vouches for a mirror on this node: only if the node is
 * in the role, and on the timeline, it had when the report was made. A promotion
 * changes both, so a standby's report is void on the promoted node at once.
 */
static bool
qs_report_vouches(const QsLsnEntry *e)
{
	return e->in_recovery == RecoveryInProgress() && e->tli == qs_node_tli();
}

/*
 * A join domain column this node reports complete (quicksilver.report_join_complete).
 * An entry exists only while its column is complete: an incomplete report removes it.
 * The epoch is unique per insertion (QsShared.join_seq), so a scan that compared the
 * column under one epoch sees another after any report in between, even one that was
 * followed by a complete report again. Nothing here survives a postmaster restart.
 */
typedef struct QsJoinKey
{
	Oid			dbid;
	Oid			relid;
	char		column[NAMEDATALEN];
} QsJoinKey;

typedef struct QsJoinEntry
{
	QsJoinKey	key;
	uint64		epoch;
} QsJoinEntry;

#define QS_JOIN_MAX 1024

/* A join column a scan compares as companions, with the epoch its report had when checked. */
typedef struct QsJoinSeen
{
	Oid			relid;
	char		column[NAMEDATALEN];
	uint64		epoch;
} QsJoinSeen;

typedef struct QsShared
{
	LWLock	   *lock;
	pg_atomic_uint64 reasons[QR_NREASONS];
	pg_atomic_uint64 dropped;
	ConditionVariable reported;	/* an applied LSN was reported: wakes statements waiting for their mirror */
	pg_atomic_uint64 join_gen;	/* moves whenever a join column is reported complete or incomplete */
	uint64		join_seq;		/* under the lock: the epoch of the last column made complete */
} QsShared;

static QsShared *qs_shared = NULL;
static HTAB *qs_stat_hash = NULL;
static HTAB *qs_lsn_hash = NULL;
static HTAB *qs_join_hash = NULL;

#define QS_LSN_MAX 1024

/* ---------------------------------------------------------------- backend caches */

typedef enum
{
	QA_TYPE,
	QA_OPER,
	QA_FUNC,
	QA_AGG,
	QA_WINDOW,
	QA_CAST,
} QsAllowKind;

typedef enum
{
	QC_NONE,					/* valid only when no collation is involved */
	QC_ANY,						/* insensitive to the collation */
	QC_DETERMINISTIC,			/* equality: any deterministic collation */
	QC_C,						/* ordering: only C/POSIX */
} QsCollRule;

typedef struct QsAllowKey
{
	int32		kind;
	Oid			oid;
	Oid			oid2;
} QsAllowKey;

typedef struct QsAllowEntry
{
	QsAllowKey	key;
	int32		coll;
	bool		need_typmod;	/* type: its scale must be known statically */
	bool		finite;			/* type: a column must be asserted free of +-infinity */
	bool		io;				/* cast: admitted as an I/O conversion too */
	bool		cmp;			/* operator: a comparison; its result does not depend on its operands' scale */
	bool		cmp_only;		/* function: only as the direct operand of a comparison */
	bool		errors;			/* PostgreSQL can raise an error from it that the mirror may never evaluate */
	bool		zone;			/* function: its result depends on the session TimeZone; see qs_check_zone */
	bool		constpos;		/* function: exact only with constant positions (substring) */
	bool		bucket;			/* function: width_bucket over integer constants; see qs_check_bucket */
	bool		zone_cast;		/* function: a date-to-timestamptz conversion; the "timezone_date" table admits the zone */
} QsAllowEntry;

typedef struct QsNameEntry
{
	char		name[64];		/* "node:BoolExpr", "feature:order_by" */
} QsNameEntry;

typedef struct QsMirror
{
	Oid			heap;			/* hash key */
	Oid			mirror;
	bool		usable;
	bool		transient;		/* the reason is a lock or a cancel: the entry is built again when asked for */
	bool		rls;
	char	   *reason;
	char	   *heapname;
	int64		max_lag;		/* bytes; -1: the GUC */
	XLogRecPtr	table_lsn;
	List	   *finite_cols;	/* names asserted to hold no +-infinity */
	int			natts;
	bool	   *col_ok;			/* [attno - 1] */
	char	  **col_why;
	List	   *joins;			/* QsJoinExp: the companions the subquery carries */
	Query	   *subquery;		/* SELECT <heap columns> [, companions] FROM mirror, rewritten */
	uint64		key;			/* qs_mirror_key of the registry it was built under */
	uint64		epoch;			/* qs_relcache_epoch when it was built began: a watched relation changed since, it is built again */
	bool		subq_hashed;	/* subq_hash is the hash of subquery's text, computed once (qs_fp_mirror) */
	uint64		subq_hash;
	bool		fp_valid;		/* fp is the entry's fingerprint; cleared whenever the entry is built or copied */
	uint64		fp;
} QsMirror;

/* One row of quicksilver.join_domains (all of them are kept, in qs_cache_cxt). */
typedef struct QsJoinRow
{
	Oid			heap;
	char	   *column;
	char	   *domain;
	char	   *companion;
} QsJoinRow;

/* A companion the mirror's subquery exposes: resno is its target entry, 0 if none. */
typedef struct QsJoinExp
{
	AttrNumber	attno;			/* the heap column */
	char	   *domain;
	char	   *companion;
	char	   *column;			/* the heap column's name: the join report is keyed by it */
	AttrNumber	resno;
} QsJoinExp;

/* An equality of two uuid columns of mirrored relations found in the join tree. */
typedef struct QsJoinCand
{
	OpExpr	   *op;
	int			rta;
	AttrNumber	atta;
	QsMirror   *ma;
	int			rtb;
	AttrNumber	attb;
	QsMirror   *mb;
} QsJoinCand;

typedef struct QsWatch
{
	Oid			relid;
} QsWatch;

typedef struct QsDecisionCache
{
	uint64		queryid;		/* hash key */
	uint64		generation;
	bool		negative;
	bool		no_params;
	int32		reason;
	TimestampTz expires;		/* 0: with the generation */
	char		detail[QS_DETAIL_LEN];
} QsDecisionCache;

static MemoryContext qs_cache_cxt = NULL;
static bool qs_cache_valid = false;
static bool qs_loading = false;		/* qs_load_registry runs: nothing may use the registry */
static int	qs_in_ext = 0;			/* hooks and SQL functions of this extension on the stack */
static int	qs_pinned = 0;			/* planner calls on the stack: each may hold registry pointers (qs_retire_sweep) */
static List *qs_retired = NIL;		/* earlier generations of qs_cache_cxt: deleted by qs_retire_sweep */
static bool qs_installed = false;	/* the extension exists in this database */
static bool qs_version_warned = false;	/* this backend has said that the extension SQL is not QS_SQL_VERSION */
static uint64 qs_registry_fp = 0;	/* digest of the registry as loaded (qs_registry_digest); 0 when not installed */
static bool qs_registry_blocked = false;	/* the last load could not lock the registry tables without waiting */
static Oid	qs_mirrors_relid = InvalidOid;
static Oid	qs_allowlist_relid = InvalidOid;
static Oid	qs_lakes_relid = InvalidOid;

/*
 * quicksilver.join_domains: the uuid columns that are compared for equality
 * across tables, and the companion column the sidecar gives each (docs/16,
 * "Join domains"). A rewrite is only ever made from these rows, and only where
 * both columns are in the same domain: then the mirror's equality of the two
 * companions is the heap's equality of the two uuids (the companions are a
 * bijection of the values, and NULL maps to NULL). Optional: an installation
 * without the table has no join rewrites.
 */
static Oid	qs_joins_relid = InvalidOid;

/*
 * quicksilver.allowlist_override and allowlist_deleted: the operator's changes to the allowlist (see
 * qs_fix_load below). Optional, as join_domains is: an extension without them has none to apply.
 */
static Oid	qs_allowover_relid = InvalidOid;
static Oid	qs_deleted_relid = InvalidOid;
static List *qs_join_rows = NIL;	/* QsJoinRow, in qs_cache_cxt */
static bool qs_join_domains = true;	/* quicksilver.join_domains */
static int	qs_join_keys_now = 0;	/* rewritten by the decision being made: EXPLAIN */
static List *qs_join_used_now = NIL;	/* the join domain columns those rewrites compare: (heap oid, column) */
static int	qs_zone_flags_now = 0;	/* the decision being made: QS_ZONE_* of the time zone it depends on */
static char *qs_fold_zone_now = NULL;	/* the TimeZone the decision folded in, if it folded a stable value (qs_fold_stamp) */
static char *qs_fold_xact_now = NULL;	/* the transaction the decision folded in (start:lxid), if it read the clock */
static List *qs_fold_list = NIL;	/* the stable folds of the decision being made (QS_FOLD_MARK) */
static List *qs_fold_used_now = NIL;	/* the expressions the mirror's parameters come from, in $n order */

/*
 * The one operator the rewrite compares companions with: =(bigint,bigint), and
 * the default =(uuid,uuid) it replaces. Built-in OIDs; the allowlist must hold
 * the first (qs_join_apply checks it), and a rewrite is only of the second.
 */
#define QS_OID_INT8EQ	410		/* the operator =(bigint,bigint); its function int8eq is 467 */
#define QS_OID_UUIDEQ	2972	/* the operator =(uuid,uuid) */

/*
 * A DuckLake the mirror relations read (quicksilver.lakes). pg_duckdb's DuckDB
 * lives in the backend, so a lake has to be attached once in every session
 * before a mirror relation over it can be planned. The extension does that
 * itself, the first time it is about to ask the mirror, and only if the
 * catalog file is on this node: there is no login trigger to lock anybody out,
 * and a session that was open before the lake existed is routed all the same.
 */
typedef struct QsLake
{
	char	   *alias;
	char	   *catalog;
} QsLake;
static List *qs_lakes = NIL;	/* QsLake, in qs_cache_cxt */
static bool qs_lakes_attached = false;	/* in this backend, for this load of the registry */
static uint64 qs_lakes_fp_attached = 0;	/* qs_lakes_digest of the lakes that were attached */
static TimestampTz qs_attach_retry_at = 0;
/*
 * Why the last attachment failed, in words (docs/40, "Promotion"): the lake
 * whose catalog is not on this node, is outside duckdb.allowed_directories, or
 * that DuckDB refused. Read by the decision that falls back to the heap for
 * it, and warned about once per backend when the catalog is there and the
 * attachment still fails: that is a configuration, not a standby that has no
 * mirror yet. qs_duck_error is DuckDB's own message from the last raw
 * statement that failed.
 */
static char qs_attach_problem[QS_DETAIL_LEN] = "";
static bool qs_attach_warned = false;
static char qs_duck_error[QS_DETAIL_LEN] = "";

/*
 * pg_duckdb's own state, as far as this extension has to know it.
 *
 * qs_duck_foreign: something other than this extension has used DuckDB in the
 * current transaction (a statement pg_duckdb planned itself, a function of
 * its schema, a CALL). Its DuckDB transaction is not ours to end, and its
 * lake snapshot is not one a freshness check approved: no routing until the
 * transaction is over.
 *
 * qs_attach_open: a lake was attached inside a DuckDB transaction that has not
 * committed yet; if the PostgreSQL transaction aborts, the attachment is gone.
 *
 * qs_mirror_live: mirror nodes started and not ended. An abort with one live
 * leaves DuckDB's connection holding an open result, and every later statement
 * is refused ("connection has an open result"): qs_duck_dirty asks for the
 * instance to be recycled before the mirror is asked again.
 */
static bool qs_duck_foreign = false;
/*
 * DuckDB may hold a transaction of this session's: a DuckDB statement ran since the last point where the
 * router ended its transaction (qs_duck_end), or this transaction began one. pg_duckdb refuses a
 * subtransaction while it does (its callback raises a FATAL error), so the mirror is not built then
 * (qs_build_mirror). Cleared where the transaction ends, and where qs_duck_end has ended it.
 */
static bool qs_duck_used = false;
static bool qs_attach_open = false;
static int	qs_mirror_live = 0;
static bool qs_duck_dirty = false;

/*
 * The DuckDB instance of this backend is recycled (qs_duck_recycle) at the start of a top-level
 * SELECT, where pg_duckdb allows it (qs_recycle_point). Why:
 *
 * qs_duck_due: a recycle is wanted: the instance is dirty (qs_duck_dirty), or the router has run
 * quicksilver.recycle_after_statements statements on it, or its private memory has grown by
 * quicksilver.recycle_above_mb since it was first used (qs_duck_count). A recycle that is not
 * possible yet is tried again at the next top-level SELECT.
 *
 * qs_duck_stmts: DuckDB statements the router has started on this instance. qs_duck_base_kb:
 * private anonymous memory (KB) when the instance was first used, -1 until then. qs_recycles_total:
 * recycles of this backend's instance (quicksilver.duck_recycles()).
 */
static bool qs_duck_due = false;
static int64 qs_duck_stmts = 0;
static long qs_duck_base_kb = -1;
static int64 qs_recycles_total = 0;
static bool qs_recycle_refused_logged = false;
static HTAB *qs_mirror_hash = NULL;
static HTAB *qs_allow_hash = NULL;
static HTAB *qs_name_hash = NULL;
static HTAB *qs_watch_hash = NULL;	/* lives in TopMemoryContext: read by callbacks */
static HTAB *qs_decision_hash = NULL;
/*
 * An entry of the mirror hash is kept from one registry generation to the next when nothing it was built
 * from changed: the registry rows it names, the allowlist and join domains (qs_mirror_key), and the
 * relcache of its heap and mirror relations (qs_relcache_epoch). qs_prev_mirror_hash is the hash of the
 * generation being replaced, while a load runs; its entries are copied, never shared.
 */
static uint64 qs_relcache_epoch = 1;
static uint64 qs_mirror_key_cur = 0;
static HTAB *qs_prev_mirror_hash = NULL;
static uint64 qs_generation = 1;
static uint64 qs_load_count = 0;	/* times this backend has loaded the registry */
static uint64 qs_lsn_swept = 0;	/* qs_load_count when it last swept the applied-LSN table */
static List *qs_load_problems = NIL;	/* strings, in qs_cache_cxt */

/* per-backend state */
static int	qs_nesting = 0;
static bool qs_in_begin = false;	/* qs_record is being called by a routed plan, not the planner */
static bool qs_busy = false;
static bool qs_explain_into = false;
static bool qs_registry_moved = false;
static XLogRecPtr qs_decide_now = InvalidXLogRecPtr;	/* what the statement being planned can see */
static bool qs_decide_again = false;	/* this is the last of QS_DECIDE_ATTEMPTS attempts */
#define QS_DECIDE_ATTEMPTS 4	/* a decision moved by a real change is made again at most this many times */

/*
 * The lake snapshot a transaction reads.
 *
 * pg_duckdb runs one DuckDB transaction per PostgreSQL transaction, and a
 * DuckLake transaction reads one snapshot of the lake: the one that was
 * current when the transaction first touched it. For a statement that is
 * planned and then run, that is when pg_duckdb PLANS it. So the applied LSNs
 * that describe what a routed statement will read are the ones reported
 * BEFORE DuckDB is first asked anything in this transaction, and a report
 * that arrives later says nothing about it: believing one answered a
 * statement from a snapshot older than the freshness check had just
 * approved (found by validate/real/freshness.py; docs/40).
 *
 * qs_pin() records every mirror's reported LSN at that moment; for the rest
 * of the transaction qs_applied_at() answers from the record. Waiting for a
 * mirror to catch up is therefore only possible before the pin.
 */
typedef struct QsPin
{
	Oid			heap;
	XLogRecPtr	lsn;
	XLogRecPtr	last;			/* see QsLsnEntry.last */
} QsPin;
static bool qs_xact_pinned = false;
static int	qs_npins = 0;
static int	qs_pins_cap = 0;
static QsPin *qs_pins = NULL;
/*
 * The role and timeline the pins were taken under. A promotion inside a
 * transaction block changes both, and the pins then vouch for nothing: the
 * read path answers "not vouched" for them, as it does for a live report.
 */
static bool qs_pin_recovery = false;
static TimeLineID qs_pin_tli = 0;

/* Why a mirror has no applied LSN on this node (qs_applied_at); OK when it has one. */
typedef enum QsApplied
{
	QS_APPLIED_OK,				/* the LSN is set */
	QS_APPLIED_NONE,			/* nothing reported for it on this node */
	QS_APPLIED_BLOCKED,			/* reported 0/0: not to be read here */
	QS_APPLIED_UNVOUCHED,		/* reported in another role or on another timeline */
	QS_APPLIED_UNPINNED,		/* registered after this transaction's snapshot was fixed */
	QS_APPLIED_STARTING			/* the sidecar is starting and will report: the only state a statement waits in */
} QsApplied;

/* the plan whose freshness was decided when it was made, in this transaction; used once */
static void *qs_gated_plan = NULL;
static double qs_gated_waited_ms = 0;
static LocalTransactionId qs_gated_lxid = InvalidLocalTransactionId;
static TimestampTz qs_gated_stmt = 0;	/* the client statement that made it */

typedef struct QsLast
{
	bool		valid;
	bool		fresh;			/* set since the EXPLAIN hook last looked */
	bool		mirror;
	int			reason;
	uint64		queryid;
	double		cost;
	double		rows;
	char		detail[QS_DETAIL_LEN];
	StringInfoData constructs;	/* JSON array */
} QsLast;

static QsLast qs_last;

/* hooks */
static planner_hook_type prev_planner_hook = NULL;
static ExecutorStart_hook_type prev_ExecutorStart = NULL;
static ExecutorRun_hook_type prev_ExecutorRun = NULL;
static ExecutorFinish_hook_type prev_ExecutorFinish = NULL;
static ProcessUtility_hook_type prev_ProcessUtility = NULL;
static ExplainOneQuery_hook_type prev_ExplainOneQuery = NULL;
static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

void		_PG_init(void);

PG_FUNCTION_INFO_V1(qs_changed);
PG_FUNCTION_INFO_V1(qs_report_applied_lsn);
PG_FUNCTION_INFO_V1(qs_report_applied_lsn_last);
PG_FUNCTION_INFO_V1(qs_report_starting);
PG_FUNCTION_INFO_V1(qs_report_join_complete);
PG_FUNCTION_INFO_V1(qs_mirror_status);
PG_FUNCTION_INFO_V1(qs_check);
PG_FUNCTION_INFO_V1(qs_last_decision);
PG_FUNCTION_INFO_V1(qs_forget_last);
PG_FUNCTION_INFO_V1(qs_decisions);
PG_FUNCTION_INFO_V1(qs_reasons);
PG_FUNCTION_INFO_V1(qs_reset);
PG_FUNCTION_INFO_V1(qs_allowlist_problems);
PG_FUNCTION_INFO_V1(qs_decision_work);

/*
 * The work the last routing decision of this session did on the mirror entries: what it copied, what
 * it fingerprinted and serialized, and what it walked. Per decision (reset when qs_decide starts), so
 * that the regression test can hold the cost of a statement to the columns it reads, not the table's
 * width (quicksilver.decision_work()).
 */
typedef struct QsWork
{
	int64		targets_copied;		/* target list entries copied into a routed subquery */
	int64		fp_columns;			/* columns walked to build a mirror entry's fingerprint */
	int64		nodes_serialized;	/* subqueries serialized to build a fingerprint */
	int64		vars_walked;		/* Vars examined when a mirror subquery was trimmed */
} QsWork;

static QsWork qs_work;
PG_FUNCTION_INFO_V1(qs_attach_lakes_sql);
PG_FUNCTION_INFO_V1(qs_duck_recycles);

/* ================================================================ constructs */

typedef struct QsConstruct
{
	const char *kind;
	char	   *ident;
	char	   *detail;
} QsConstruct;

typedef struct QsWalk
{
	List	   *constructs;		/* QsConstruct: everything not on the allowlist */
	List	   *mirrors;		/* QsMirror: relations read, each once */
	int			n_unmirrored;
	bool		has_extern_param;
	Bitmapset  *params;
	bool		zone_used;		/* a time-zone dependent function is in the statement */
	bool		zone_hour;	/* ... and one of them truncates to the hour */
	bool		bucket_used;	/* a width_bucket is in the statement: qs_bucket_mutator rewrites it */
	bool		zone_cast;	/* ... or converts a date to timestamptz (QS_ZONE_CAST) */
} QsWalk;

static void
qs_add(QsWalk *w, const char *kind, const char *ident, const char *detail)
{
	ListCell   *lc;
	QsConstruct *c;

	foreach(lc, w->constructs)
	{
		c = (QsConstruct *) lfirst(lc);
		if (strcmp(c->kind, kind) == 0 && strcmp(c->ident, ident) == 0)
			return;
	}
	c = palloc(sizeof(QsConstruct));
	c->kind = kind;
	c->ident = pstrdup(ident);
	c->detail = detail ? pstrdup(detail) : NULL;
	w->constructs = lappend(w->constructs, c);
}

static void
qs_constructs_json(StringInfo buf, List *constructs)
{
	ListCell   *lc;
	bool		first = true;

	appendStringInfoChar(buf, '[');
	foreach(lc, constructs)
	{
		QsConstruct *c = (QsConstruct *) lfirst(lc);

		if (!first)
			appendStringInfoChar(buf, ',');
		first = false;
		appendStringInfoString(buf, "{\"kind\":");
		escape_json(buf, c->kind);
		appendStringInfoString(buf, ",\"ident\":");
		escape_json(buf, c->ident);
		if (c->detail)
		{
			appendStringInfoString(buf, ",\"detail\":");
			escape_json(buf, c->detail);
		}
		appendStringInfoChar(buf, '}');
	}
	appendStringInfoChar(buf, ']');
}

static uint64 qs_mirror_key_now(void);
static bool qs_reuse_mirror(QsMirror *m);
static uint64 qs_lakes_digest(void);

/* ================================================================ cache loading */

static void
qs_relcache_cb(Datum arg, Oid relid)
{
	qs_generation++;
	if (relid == InvalidOid || (qs_watch_hash && hash_search(qs_watch_hash, &relid, HASH_FIND, NULL)))
		qs_relcache_epoch++;
	if (!qs_cache_valid)
		return;
	if (relid == InvalidOid || relid == qs_mirrors_relid || relid == qs_allowlist_relid ||
		relid == qs_lakes_relid || relid == qs_joins_relid || relid == qs_allowover_relid ||
		relid == qs_deleted_relid)
		qs_cache_valid = false;
	else if (qs_watch_hash && hash_search(qs_watch_hash, &relid, HASH_FIND, NULL))
		qs_cache_valid = false;
}

static void
qs_syscache_cb(Datum arg, int cacheid, uint32 hashvalue)
{
	qs_generation++;
	qs_cache_valid = false;
}

static void
qs_problem(const char *fmt,...) pg_attribute_printf(1, 2);

static void
qs_problem(const char *fmt,...)
{
	MemoryContext old = MemoryContextSwitchTo(qs_cache_cxt);
	char		buf[512];
	va_list		ap;

	va_start(ap, fmt);
	vsnprintf(buf, sizeof(buf), fmt, ap);
	va_end(ap);
	qs_load_problems = lappend(qs_load_problems, pstrdup(buf));
	MemoryContextSwitchTo(old);
}

/* to_regtype / to_regoperator / to_regprocedure: InvalidOid when not found */
static Oid
qs_resolve(Oid fn, const char *ident)
{
	LOCAL_FCINFO(fcinfo, 1);
	FmgrInfo	flinfo;
	Datum		d;

	fmgr_info(fn, &flinfo);
	InitFunctionCallInfoData(*fcinfo, &flinfo, 1, InvalidOid, NULL, NULL);
	fcinfo->args[0].value = CStringGetTextDatum(ident);
	fcinfo->args[0].isnull = false;
	d = FunctionCallInvoke(fcinfo);
	if (fcinfo->isnull)
		return InvalidOid;
	return DatumGetObjectId(d);
}

static char *
qs_text_attr(TupleTableSlot *slot, int attno)
{
	bool		isnull;
	Datum		d = slot_getattr(slot, attno, &isnull);

	return isnull ? NULL : TextDatumGetCString(d);
}

static bool
qs_array_has(TupleTableSlot *slot, int attno, const char *what)
{
	bool		isnull;
	Datum		d = slot_getattr(slot, attno, &isnull);
	Datum	   *elems;
	bool	   *nulls;
	int			n,
				i;

	if (isnull)
		return false;
	deconstruct_array_builtin(DatumGetArrayTypeP(d), TEXTOID, &elems, &nulls, &n);
	for (i = 0; i < n; i++)
		if (!nulls[i] && strcmp(TextDatumGetCString(elems[i]), what) == 0)
			return true;
	return false;
}

/*
 * The first option of a row that this library does not know, or NULL. An option narrows what an
 * entry admits (cmp_only, constpos, zonecast, ...). A library that ignored one it did not know would
 * admit the construct without that option's check, which is what an older library reading a newer
 * release's rows would do. Such a row is not loaded: the construct stays on the heap.
 */
static const char *
qs_array_unknown(TupleTableSlot *slot, int attno)
{
	static const char *const known[] = {"typmod", "finite", "io", "cmp", "cmp_only", "errors", "zone",
		"constpos", "bucket", "zonecast", "hour", NULL};
	bool		isnull;
	Datum		d = slot_getattr(slot, attno, &isnull);
	Datum	   *elems;
	bool	   *nulls;
	int			n,
				i,
				k;

	if (isnull)
		return NULL;
	deconstruct_array_builtin(DatumGetArrayTypeP(d), TEXTOID, &elems, &nulls, &n);
	for (i = 0; i < n; i++)
	{
		char	   *o;

		if (nulls[i])
			continue;
		o = TextDatumGetCString(elems[i]);
		for (k = 0; known[k] != NULL; k++)
			if (strcmp(o, known[k]) == 0)
				break;
		if (known[k] == NULL)
			return o;
	}
	return NULL;
}

/*
 * The operator's changes to the allowlist (docs/16, "Dump and restore"). allowlist_override holds the rows
 * that differ from their shipped form and the operator's own rows; allowlist_deleted the shipped keys the
 * operator deleted. A restore that ran its triggers applies both to allowlist. One that did not
 * (pg_restore --disable-triggers, session_replication_role = replica) leaves them unapplied, and the load
 * refuses what they name rather than admit it: an allowlist row the operator deleted is not loaded, a row
 * whose recorded values differ is not loaded, and a recorded row that is not in allowlist admits nothing.
 * Each is a problem that names the fix, quicksilver.allowlist_reapply(), which applies both tables.
 */
#define QS_FIX_KEYLEN 320
#define QS_REAPPLY_HINT "SELECT quicksilver.allowlist_reapply() applies allowlist_override and allowlist_deleted"

typedef struct QsFixEntry
{
	char		key[QS_FIX_KEYLEN];	/* kind, '\037', ident; zero-filled, and the hash compares all of it */
	char	   *value;			/* the row's other columns as text (qs_row_value); NULL for a deletion */
	bool		matched;		/* an allowlist row with this key was seen by the load */
} QsFixEntry;

static bool
qs_fix_key(char *buf, const char *kind, const char *ident)
{
	int			n;

	memset(buf, 0, QS_FIX_KEYLEN);
	n = snprintf(buf, QS_FIX_KEYLEN, "%s\037%s", kind, ident);
	return n > 0 && n < QS_FIX_KEYLEN;
}

/* the columns after kind and ident, as text: equal strings are equal rows */
static char *
qs_row_value(TupleTableSlot *slot)
{
	StringInfoData s;
	int			att;

	initStringInfo(&s);
	for (att = 3; att <= 7; att++)
	{
		bool		isnull;
		Datum		d = slot_getattr(slot, att, &isnull);

		if (isnull)
			appendStringInfoString(&s, "\001");
		else if (att == 5)
		{
			/* through the type's output function: array_out needs the FmgrInfo that DirectFunctionCall does not set */
			Oid			out;
			bool		varlena;

			getTypeOutputInfo(TEXTARRAYOID, &out, &varlena);
			appendStringInfoString(&s, OidOutputFunctionCall(out, d));
		}
		else
			appendStringInfoString(&s, TextDatumGetCString(d));
		appendStringInfoChar(&s, '\037');
	}
	return s.data;
}

static List *
qs_append_valid(List *l, Oid relid)
{
	return OidIsValid(relid) ? list_append_unique_oid(l, relid) : l;
}

/*
 * The keys of an operator-change table: allowlist_deleted (withvalue false) or allowlist_override (true).
 * NULL when the table is not there, and nothing is applied from it.
 */
static HTAB *
qs_fix_load(Oid relid, Snapshot snap, bool withvalue)
{
	HASHCTL		ctl;
	HTAB	   *h;
	Relation	rel;
	TableScanDesc scan;
	TupleTableSlot *slot;

	if (!OidIsValid(relid))
		return NULL;
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = QS_FIX_KEYLEN;
	ctl.entrysize = sizeof(QsFixEntry);
	ctl.hcxt = CurrentMemoryContext;
	h = hash_create("quicksilver operator changes", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	rel = table_open(relid, AccessShareLock);
	if (RelationGetDescr(rel)->natts != (withvalue ? 7 : 2))
	{
		qs_problem("%s: unexpected table shape", RelationGetRelationName(rel));
		table_close(rel, AccessShareLock);
		hash_destroy(h);
		return NULL;
	}
	scan = table_beginscan(rel, snap, 0, NULL);
	slot = table_slot_create(rel, NULL);
	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		char	   *kind = qs_text_attr(slot, 1);
		char	   *ident = qs_text_attr(slot, 2);
		char		keybuf[QS_FIX_KEYLEN];
		QsFixEntry *e;

		if (!kind || !ident)
			continue;
		if (!qs_fix_key(keybuf, kind, ident))
		{
			qs_problem("%s %s: too long to be checked against the operator's changes, not admitted", kind, ident);
			continue;
		}
		e = hash_search(h, keybuf, HASH_ENTER, NULL);
		e->value = withvalue ? qs_row_value(slot) : NULL;
		e->matched = false;
	}
	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	table_close(rel, AccessShareLock);
	return h;
}

/* A recorded row that no allowlist row of the load matched: it is not admitted, and the problem says so. */
static void
qs_fix_unmatched(HTAB *h)
{
	HASH_SEQ_STATUS seq;
	QsFixEntry *e;

	hash_seq_init(&seq, h);
	while ((e = hash_seq_search(&seq)) != NULL)
	{
		char		name[QS_FIX_KEYLEN];
		char	   *p;

		if (e->matched)
			continue;
		memcpy(name, e->key, QS_FIX_KEYLEN);
		for (p = name; *p; p++)
			if (*p == '\037')
				*p = ' ';
		qs_problem("%s: the operator's row (allowlist_override) is not in allowlist, so it admits nothing; %s",
				   name, QS_REAPPLY_HINT);
	}
}

static void
qs_fix_free(HTAB *h)
{
	HASH_SEQ_STATUS seq;
	QsFixEntry *e;

	if (h == NULL)
		return;
	hash_seq_init(&seq, h);
	while ((e = hash_seq_search(&seq)) != NULL)
		if (e->value != NULL)
			pfree(e->value);
	hash_destroy(h);
}

/* allowlist columns: kind, ident, collation, volatility, options, verified_by, note */
static void
qs_load_allowlist(Snapshot snap)
{
	Relation	rel = table_open(qs_allowlist_relid, AccessShareLock);
	TableScanDesc scan = table_beginscan(rel, snap, 0, NULL);
	TupleTableSlot *slot = table_slot_create(rel, NULL);
	HTAB	   *fix_del = NULL;
	HTAB	   *fix_over = NULL;

	if (RelationGetDescr(rel)->natts < 6)
	{
		qs_problem("allowlist: unexpected table shape");
		goto done;
	}
	fix_del = qs_fix_load(qs_deleted_relid, snap, false);
	fix_over = qs_fix_load(qs_allowover_relid, snap, true);
	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		char	   *kind = qs_text_attr(slot, 1);
		char	   *ident = qs_text_attr(slot, 2);
		char	   *coll = qs_text_attr(slot, 3);
		char	   *vol = qs_text_attr(slot, 4);
		char	   *verified = qs_text_attr(slot, 6);
		QsAllowKey	key;
		QsAllowEntry *e;
		Oid			funcid = InvalidOid;
		bool		found;

		if (!kind || !ident || !coll || !vol)
			continue;
		if (fix_del != NULL || fix_over != NULL)
		{
			char		keybuf[QS_FIX_KEYLEN];
			QsFixEntry *ov = NULL;

			if (!qs_fix_key(keybuf, kind, ident))
			{
				qs_problem("%s %s: too long to be checked against the operator's changes, not admitted", kind, ident);
				continue;
			}
			if (fix_over != NULL)
			{
				ov = hash_search(fix_over, keybuf, HASH_FIND, NULL);
				if (ov != NULL)
					ov->matched = true;
			}
			if (fix_del != NULL && hash_search(fix_del, keybuf, HASH_FIND, NULL) != NULL)
			{
				qs_problem("%s %s: the operator deleted it (allowlist_deleted), but the row is here: not loaded; %s",
						   kind, ident, QS_REAPPLY_HINT);
				continue;
			}
			if (ov != NULL)
			{
				char	   *now = qs_row_value(slot);
				bool		same = strcmp(now, ov->value) == 0;

				pfree(now);
				if (!same)
				{
					qs_problem("%s %s: the row differs from the operator's (allowlist_override), so it is not loaded; %s",
							   kind, ident, QS_REAPPLY_HINT);
					continue;
				}
			}
		}
		if (!verified || verified[0] == '\0')
		{
			qs_problem("%s %s: no verified_by, ignored", kind, ident);
			continue;
		}
		{
			const char *unknown = qs_array_unknown(slot, 5);

			if (unknown != NULL)
			{
				qs_problem("%s %s: option \"%s\" is not known to this library, ignored", kind, ident, unknown);
				continue;
			}
		}
		memset(&key, 0, sizeof(key));
		if (strcmp(kind, "timezone") == 0)
		{
			/*
			 * A time zone whose date_trunc agrees with the mirror's: named
			 * "timezone:<zone>", and "timezone_hour:<zone>" when its entry says hour
			 * too. Read by qs_zone_ok; nothing else is ever looked up under these names.
			 */
			char		name[64];

			if (strlen(ident) > 40)
			{
				qs_problem("%s %s: cannot be allowlisted", kind, ident);
				continue;
			}
			memset(name, 0, sizeof(name));
			snprintf(name, sizeof(name), "timezone:%s", ident);
			hash_search(qs_name_hash, name, HASH_ENTER, NULL);
			if (qs_array_has(slot, 5, "hour"))
			{
				memset(name, 0, sizeof(name));
				snprintf(name, sizeof(name), "timezone_hour:%s", ident);
				hash_search(qs_name_hash, name, HASH_ENTER, NULL);
			}
			continue;
		}
		if (strcmp(kind, "timezone_date") == 0)
		{
			/*
			 * A time zone in which date-to-timestamptz agrees with the mirror's
			 * (validate/tz_date.py): "timezone_date:<zone>". Read by qs_check_zone_cast and qs_zone_check.
			 */
			char		name[64];

			if (strlen(ident) > 40)
			{
				qs_problem("%s %s: cannot be allowlisted", kind, ident);
				continue;
			}
			memset(name, 0, sizeof(name));
			snprintf(name, sizeof(name), "timezone_date:%s", ident);
			hash_search(qs_name_hash, name, HASH_ENTER, NULL);
			continue;
		}
		if (strcmp(kind, "node") == 0 || strcmp(kind, "feature") == 0)
		{
			char		name[64];

			/* a node this code does not know is never safe, whatever the table says */
			if (strncmp(ident, "tag", 3) == 0 || strlen(kind) + strlen(ident) + 2 > sizeof(name))
			{
				qs_problem("%s %s: cannot be allowlisted", kind, ident);
				continue;
			}
			memset(name, 0, sizeof(name));
			snprintf(name, sizeof(name), "%s:%s", kind, ident);
			hash_search(qs_name_hash, name, HASH_ENTER, NULL);
			continue;
		}
		else if (strcmp(kind, "type") == 0)
		{
			key.kind = QA_TYPE;
			key.oid = qs_resolve(F_TO_REGTYPE, ident);
		}
		else if (strcmp(kind, "operator") == 0)
		{
			key.kind = QA_OPER;
			key.oid = qs_resolve(F_TO_REGOPERATOR, ident);
			if (OidIsValid(key.oid))
				funcid = get_opcode(key.oid);
		}
		else if (strcmp(kind, "function") == 0 || strcmp(kind, "aggregate") == 0 ||
				 strcmp(kind, "window") == 0)
		{
			char		prokind;

			key.kind = kind[0] == 'f' ? QA_FUNC : kind[0] == 'a' ? QA_AGG : QA_WINDOW;
			key.oid = funcid = qs_resolve(F_TO_REGPROCEDURE, ident);
			if (OidIsValid(funcid))
			{
				prokind = get_func_prokind(funcid);
				if ((key.kind == QA_FUNC && prokind != PROKIND_FUNCTION) ||
					(key.kind == QA_AGG && prokind != PROKIND_AGGREGATE) ||
					(key.kind == QA_WINDOW && prokind != PROKIND_WINDOW && prokind != PROKIND_AGGREGATE))
				{
					qs_problem("%s %s: is not a %s", kind, ident, kind);
					continue;
				}
				if (key.kind != QA_FUNC)
					funcid = InvalidOid;	/* aggregates: volatility is the transition's, immutable by rule */
			}
		}
		else if (strcmp(kind, "cast") == 0)
		{
			char	   *arrow = strstr(ident, "->");

			key.kind = QA_CAST;
			if (arrow)
			{
				char	   *src = pnstrdup(ident, arrow - ident);

				key.oid = qs_resolve(F_TO_REGTYPE, src);
				key.oid2 = qs_resolve(F_TO_REGTYPE, arrow + 2);
				if (!OidIsValid(key.oid2))
					key.oid = InvalidOid;
			}
		}
		else
		{
			qs_problem("%s %s: unknown kind", kind, ident);
			continue;
		}
		if (!OidIsValid(key.oid))
		{
			qs_problem("%s %s: does not resolve in pg_catalog", kind, ident);
			continue;
		}

		/*
		 * A function that is not immutable depends on the session (time zone,
		 * DateStyle, the clock, search_path). It is admitted only by an entry
		 * that says so: somebody has to have looked at that dependence.
		 */
		if (OidIsValid(funcid))
		{
			char		actual = func_volatile(funcid);

			if ((actual == PROVOLATILE_STABLE && strcmp(vol, "immutable") == 0) ||
				(actual == PROVOLATILE_VOLATILE && strcmp(vol, "volatile") != 0))
			{
				qs_problem("%s %s: is %s but the entry says %s", kind, ident,
						   actual == PROVOLATILE_STABLE ? "stable" : "volatile", vol);
				continue;
			}
		}

		e = hash_search(qs_allow_hash, &key, HASH_ENTER, &found);
		e->coll = strcmp(coll, "any") == 0 ? QC_ANY :
			strcmp(coll, "deterministic") == 0 ? QC_DETERMINISTIC :
			strcmp(coll, "c") == 0 ? QC_C : QC_NONE;
		e->need_typmod = qs_array_has(slot, 5, "typmod");
		e->finite = qs_array_has(slot, 5, "finite");
		e->io = qs_array_has(slot, 5, "io");
		e->cmp = qs_array_has(slot, 5, "cmp");
		e->cmp_only = qs_array_has(slot, 5, "cmp_only");
		e->errors = qs_array_has(slot, 5, "errors");
		e->zone = qs_array_has(slot, 5, "zone");
		e->constpos = qs_array_has(slot, 5, "constpos");
		e->bucket = qs_array_has(slot, 5, "bucket");
		e->zone_cast = qs_array_has(slot, 5, "zonecast");
	}
	if (fix_over != NULL)
		qs_fix_unmatched(fix_over);
done:
	qs_fix_free(fix_del);
	qs_fix_free(fix_over);
	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	table_close(rel, AccessShareLock);
}

static void
qs_watch(Oid relid)
{
	if (OidIsValid(relid))
		hash_search(qs_watch_hash, &relid, HASH_ENTER, NULL);
}

static QsAllowEntry *qs_allow_lookup(QsAllowKind kind, Oid oid, Oid oid2);
static bool qs_must_rethrow(int sqlerrcode);
static bool qs_mirror_error_ok(ErrorData *ed);
static void qs_rethrow(ErrorData *ed);
static bool qs_fold_check(const char *zone_then, const char *xact_then, char *why, size_t whylen);

/* How a mirror column of type (mtype, mmod) becomes the heap's (htype, hmod). */
static bool
qs_storage_cast_ok(Oid htype, int32 hmod, Oid mtype, int32 mmod, bool *need_cast)
{
	*need_cast = true;
	/*
	 * char(n) is stored padded to n, as its output prints it. Whichever text type the mirror declares
	 * (the sidecar's view casts the DuckLake text to character(n)), the routed subquery trims the
	 * value (qs_build_mirror_body), so the engine's comparisons are PostgreSQL's bpchar comparisons.
	 * The untrimmed column is never exposed. A char column with no length is not exposed either: its
	 * values are not padded, so the trimmed form would not be its output.
	 */
	if (htype == BPCHAROID)
	{
		if (hmod < 0)
			return false;
		if (mtype == BPCHAROID)
			return mmod == hmod;
		return mtype == TEXTOID;
	}
	if (htype == mtype)
	{
		if (hmod == mmod)
		{
			*need_cast = false;
			return true;
		}
		return hmod >= 0;		/* the mirror is wider; narrowing back is exact */
	}
	if ((htype == INT2OID || htype == INT4OID) && mtype == INT8OID)
		return true;
	if (htype == INT2OID && mtype == INT4OID)
		return true;
	if (htype == UUIDOID && mtype == TEXTOID)
		return true;
	if (htype == VARCHAROID && mtype == TEXTOID)
		return true;
	return false;
}

/*
 * The type, typmod and collation of one column of a mirror relation, by number, from a single
 * catalog lookup that cannot fail: false if the column is no longer there. The relation can be
 * dropped or altered by an invalidation accepted at any lookup of the build (a standby replays the
 * sidecar's DROP VIEW while a backend loads the registry); nothing may then look it up again
 * through an error path (get_atttypetypmodcoll raises one).
 */
/*
 * Names DuckDB does not take bare in the text pg_duckdb writes for a mirror
 * subquery (the SELECT list, the CAST and alias forms, the FROM alias), measured
 * against DuckDB 2.0.1 in those three shapes: the 105 words that fail in one of
 * them, plus COLUMNS, EXCLUDE and REPLACE, which DuckDB reads as star modifiers.
 * PostgreSQL's quote_identifier leaves most of these bare, so pg_duckdb writes
 * them that way, and DuckDB then either fails (AT, PIVOT, QUALIFY, ...) or may
 * read the name as something else. On the stock build a column or table named
 * so is not mirrored: the statement is answered by the heap, with the name in
 * its reason. The patched pg_duckdb quotes them, and then the refusal is lifted
 * (qs_duck_keyword_refused). The mirror's own column names are the sidecar's,
 * quoted by its view generator.
 * Sorted, for bsearch; lower case, compared without regard to case.
 */
static const char *const qs_duck_keywords[] = {
	"all", "analyse", "analyze", "and", "anti", "any", "array", "as", "asc", "asof", "asymmetric",
	"at", "authorization", "binary", "both", "by", "case", "cast", "check", "collate",
	"collation", "column", "columns", "concurrently", "constraint", "create", "cross", "default",
	"deferrable", "desc", "describe", "distinct", "do", "else", "end", "except", "exclude",
	"false", "fetch", "for", "foreign", "freeze", "from", "full", "glob", "group", "having",
	"ilike", "in", "initially", "inner", "intersect", "into", "is", "isnull", "join", "lambda",
	"lateral", "leading", "left", "like", "limit", "natural", "not", "notnull", "null", "offset",
	"on", "only", "or", "order", "outer", "overlaps", "pivot", "pivot_longer", "pivot_wider",
	"placing", "positional", "primary", "qualify", "references", "replace", "returning", "right",
	"select", "semi", "show", "similar", "some", "summarize", "symmetric", "table", "tablesample",
	"then", "to", "trailing", "true", "union", "unique", "unpack", "unpivot", "using", "variadic",
	"verbose", "when", "where", "window", "with",
};

static int
qs_duck_keyword_cmp(const void *a, const void *b)
{
	return pg_strcasecmp(*(const char *const *) a, *(const char *const *) b);
}

static bool
qs_duck_keyword(const char *name)
{
	const char *key = name;

	return bsearch(&key, qs_duck_keywords, lengthof(qs_duck_keywords), sizeof(char *),
				   qs_duck_keyword_cmp) != NULL;
}

/*
 * The patched pg_duckdb quotes every name in the list above in the DuckDB SQL it
 * writes, and defines duckdb.quotes_duckdb_keywords to say so (docs/40, "Keyword
 * names"). Only then is a name in the list safe to mirror; the stock build writes
 * it bare, and a table with one stays on the heap.
 */
static bool
qs_duck_keyword_refused(const char *name)
{
	const char *quoted = GetConfigOption("duckdb.quotes_duckdb_keywords", true, false);

	if (quoted != NULL && strcmp(quoted, "on") == 0)
		return false;
	return qs_duck_keyword(name);
}

static bool
qs_mirror_att(Oid rel, AttrNumber attno, Oid *type, int32 *typmod, Oid *coll)
{
	HeapTuple	tp = SearchSysCache2(ATTNUM, ObjectIdGetDatum(rel), Int16GetDatum(attno));
	Form_pg_attribute att;

	if (!HeapTupleIsValid(tp))
		return false;
	att = (Form_pg_attribute) GETSTRUCT(tp);
	*type = att->atttypid;
	*typmod = att->atttypmod;
	*coll = att->attcollation;
	ReleaseSysCache(tp);
	return true;
}

static void qs_build_mirror_body(QsMirror *m);

/*
 * The lock wait that a build of a mirror entry may take on a catalog (a standby's replay holding one:
 * the mirror view's rules are read when its relcache entry is built, from pg_rewrite). Short, so that
 * the statement goes to the heap well before a deadlock would be looked for (deadlock_timeout).
 */
#define QS_BUILD_LOCK_TIMEOUT "50"

/*
 * Builds the entry (qs_build_mirror_body) where a wait is an error and not a stall. The build runs in a
 * subtransaction with a short lock_timeout, so that an error (a lock it could not get, a deadlock, a
 * cancel, a failure to parse the view) rolls back what it acquired and changed in the catalog caches,
 * and nothing it did is kept. A lock that was not available, a deadlock or a serialization failure is
 * a fact about the moment: the entry is transient and is built again when asked for. A cancel is
 * not an answer, so it goes on up. Any other error is about the mirror, as it always was.
 */
static void
qs_build_mirror(QsMirror *m)
{
	MemoryContext old = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	int			save_nest;

	/*
	 * No subtransaction in a parallel operation, and none while DuckDB may hold a transaction of this
	 * session's (qs_duck_used): the entry is built by a caller that can have one, and is tried again
	 * the next time it is asked for.
	 */
	if (IsInParallelMode() || !IsTransactionState() || qs_duck_used || qs_duck_foreign)
	{
		m->fp_valid = false;
		m->usable = false;
		m->transient = true;
		m->reason = IsInParallelMode() ? "mirror relation is not built inside a parallel operation (not waited for)"
			: "mirror relation is not built while DuckDB works in this transaction (not waited for)";
		return;
	}
	m->fp_valid = false;		/* the entry is changed below (or left unusable): its fingerprint is made again */
	save_nest = NewGUCNestLevel();
	(void) set_config_option("lock_timeout", QS_BUILD_LOCK_TIMEOUT, PGC_USERSET, PGC_S_SESSION,
							 GUC_ACTION_SAVE, true, 0, false);
	BeginInternalSubTransaction(NULL);
	PG_TRY();
	{
		qs_build_mirror_body(m);
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(old);
		CurrentResourceOwner = oldowner;
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(old);
		/* the owner a subtransaction returns to is the transaction's, not the one it began under */
		CurrentResourceOwner = oldowner;
		if (ed->sqlerrcode == ERRCODE_QUERY_CANCELED || ProcDiePending || QueryCancelPending ||
			ERRCODE_TO_CATEGORY(ed->sqlerrcode) == ERRCODE_OPERATOR_INTERVENTION)
			ThrowErrorData(ed);
		m->usable = false;
		if (ed->sqlerrcode == ERRCODE_LOCK_NOT_AVAILABLE)
		{
			m->reason = "mirror relation is locked by another session (not waited for)";
			m->transient = true;
		}
		else if (ERRCODE_TO_CATEGORY(ed->sqlerrcode) == ERRCODE_TRANSACTION_ROLLBACK)
		{
			m->reason = "mirror relation could not be read: a deadlock or serialization failure (not waited for)";
			m->transient = true;
		}
		else
		{
			m->reason = MemoryContextStrdup(qs_cache_cxt, psprintf("mirror relation cannot be read: %s", ed->message));
			m->transient = false;
		}
	}
	PG_END_TRY();
	AtEOXact_GUC(true, save_nest);
}

static void
qs_build_mirror_body(QsMirror *m)
{
	Relation	heap;
	TupleDesc	desc;
	StringInfoData sql;
	int			i;
	HeapTuple	tup;
	Form_pg_class cls;
	char		mkind;
	Oid			mowner;
	List	   *raw,
			   *rewritten;
	Query	   *q;
	MemoryContext old;
	ListCell   *lc;
	List	   *joinx = NIL;	/* QsJoinExp: the companions this subquery is to expose */
	int			ncomp;
	char	   *mnspname = NULL;	/* the mirror's names, copied while its catalog entry is held */
	char	   *mrelname = NULL;

	m->usable = false;
	m->transient = false;
	m->key = qs_mirror_key_cur;
	m->epoch = qs_relcache_epoch;	/* before anything is read: a change during the build is seen next time */
	/*
	 * Not waited for either: the registry is read for every mirror, not only
	 * the ones the statement names, so a heap relation that the statement does
	 * not read can be locked by a DDL replay, and waiting for it would be a
	 * cycle as well. A statement that names the heap has it already (re-entrant).
	 */
	if (!ConditionalLockRelationOid(m->heap, AccessShareLock))
	{
		m->reason = "heap relation is locked by another session (not waited for)";
		m->transient = true;
		return;
	}
	heap = try_table_open(m->heap, AccessShareLock);
	if (heap == NULL)
	{
		m->reason = "heap relation does not exist";
		return;
	}
	m->heapname = MemoryContextStrdup(qs_cache_cxt,
									  quote_qualified_identifier(get_namespace_name(RelationGetNamespace(heap)),
																 RelationGetRelationName(heap)));
	desc = RelationGetDescr(heap);
	m->natts = desc->natts;
	m->col_ok = MemoryContextAllocZero(qs_cache_cxt, sizeof(bool) * Max(desc->natts, 1));
	m->col_why = MemoryContextAllocZero(qs_cache_cxt, sizeof(char *) * Max(desc->natts, 1));
	m->rls = heap->rd_rel->relrowsecurity;

	if (heap->rd_rel->relkind != RELKIND_RELATION)
		m->reason = "heap relation is not a plain table (partitioned, view or foreign)";
	else if (heap->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT)
		m->reason = "heap relation is temporary or unlogged";
	else if (qs_duck_keyword_refused(RelationGetRelationName(heap)))
		m->reason = "heap relation is named like a DuckDB keyword: the mirror cannot write it in DuckDB's SQL";
	else if (IsCatalogRelation(heap))
		m->reason = "heap relation is a system catalog";
	else if (GetDatabaseEncoding() != PG_UTF8)
	{
		m->reason = "database encoding is not UTF8";
	}

		/*
		 * The mirror relation is a view of the whole table, and pg_duckdb writes
		 * its definition in DuckDB's SQL when it plans a statement over it. One
		 * column named like a DuckDB keyword and that text does not parse, or
		 * means something else: so the table is not mirrored at all (docs/40,
		 * "Keyword names").
		 */
		for (i = 0; m->reason == NULL && i < desc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(desc, i);

			if (!att->attisdropped && qs_duck_keyword_refused(NameStr(att->attname)))
				m->reason = MemoryContextStrdup(qs_cache_cxt,
												psprintf("column \"%s\" is named like a DuckDB keyword: the mirror's SQL cannot write it",
														 NameStr(att->attname)));
		}
	if (m->reason)
		goto out;

	tup = SearchSysCache1(RELOID, ObjectIdGetDatum(m->mirror));
	if (!HeapTupleIsValid(tup))
	{
		m->reason = "mirror relation does not exist";
		goto out;
	}
	cls = (Form_pg_class) GETSTRUCT(tup);
	mkind = cls->relkind;
	mowner = cls->relowner;
	mrelname = pstrdup(NameStr(cls->relname));
	mnspname = get_namespace_name(cls->relnamespace);
	initStringInfo(&sql);
	appendStringInfoString(&sql, "SELECT ");
	ReleaseSysCache(tup);
	if (mnspname == NULL)
	{
		m->reason = "mirror relation does not exist";
		goto out;
	}
	if (mkind != RELKIND_VIEW && mkind != RELKIND_RELATION && mkind != RELKIND_FOREIGN_TABLE &&
		mkind != RELKIND_MATVIEW)
	{
		m->reason = "mirror relation is not a view or table";
		goto out;
	}
	if (m->mirror == m->heap)
	{
		m->reason = "mirror relation is the heap itself";
		goto out;
	}

	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);
		AttrNumber	mattno;
		Oid			mtype;
		int32		mmod;
		Oid			mcoll;
		bool		need_cast = false;
		QsAllowEntry *ae;

		if (i > 0)
			appendStringInfoString(&sql, ", ");
		if (att->attisdropped)
		{
			appendStringInfo(&sql, "NULL::int4 AS \"qs_dropped_%d\"", i + 1);
			m->col_why[i] = "dropped";
			continue;
		}
		/* by name: the heap's attribute numbers mean nothing to the mirror */
		mattno = get_attnum(m->mirror, NameStr(att->attname));
		if (mattno <= 0)
		{
			m->col_why[i] = "not in the mirror";
			appendStringInfo(&sql, "NULL::int4 AS %s", quote_identifier(NameStr(att->attname)));
			continue;
		}
		if (!qs_mirror_att(m->mirror, mattno, &mtype, &mmod, &mcoll))
		{
			m->col_why[i] = "not in the mirror";
			appendStringInfo(&sql, "NULL::int4 AS %s", quote_identifier(NameStr(att->attname)));
			continue;
		}
		if (att->attgenerated)
			m->col_why[i] = "generated column";
		else if ((ae = qs_allow_lookup(QA_TYPE, att->atttypid, InvalidOid)) != NULL && ae->finite)
		{
			ListCell   *lf;
			bool		asserted = false;

			foreach(lf, m->finite_cols)
				if (strcmp((char *) lfirst(lf), NameStr(att->attname)) == 0)
					asserted = true;
			if (!asserted)
				m->col_why[i] = "may hold infinity, which the mirror does not keep (not in finite_columns)";
		}
		if (m->col_why[i])
			;
		else if (!qs_storage_cast_ok(att->atttypid, att->atttypmod, mtype, mmod, &need_cast))
			m->col_why[i] = "stored as a different type in the mirror";
		if (m->col_why[i])
		{
			appendStringInfo(&sql, "NULL::int4 AS %s", quote_identifier(NameStr(att->attname)));
			continue;
		}
		m->col_ok[i] = true;
		if (need_cast && att->atttypid == BPCHAROID)
			/*
			 * The engine sees the trimmed value: its CHAR(n) is a VARCHAR that keeps the value it
			 * is given, unpadded, so comparisons and the text functions take PostgreSQL's bpchar
			 * rules (trailing blanks are not significant). Output is re-padded where it is returned
			 * (qs_analyse), and LIKE, regular expressions and octet_length, which see the padding,
			 * are not allowlisted.
			 */
			appendStringInfo(&sql, "CAST(pg_catalog.rtrim(CAST(m.%s AS pg_catalog.text), ' ') AS %s) AS %s",
							 quote_identifier(NameStr(att->attname)),
							 format_type_with_typemod(att->atttypid, att->atttypmod),
							 quote_identifier(NameStr(att->attname)));
		else if (need_cast)
			appendStringInfo(&sql, "CAST(m.%s AS %s) AS %s", quote_identifier(NameStr(att->attname)),
							 format_type_with_typemod(att->atttypid, att->atttypmod),
							 quote_identifier(NameStr(att->attname)));
		else
			appendStringInfo(&sql, "m.%s", quote_identifier(NameStr(att->attname)));
	}
	/*
	 * The companions of the join domain columns (quicksilver.join_domains)
	 * that this mirror carries: a uuid column of this heap that is in the
	 * registry, whose companion the mirror relation has as a bigint. They
	 * follow the heap's columns, so every heap column keeps its position and
	 * nothing that reads by position (the substitution, the result check)
	 * sees a difference. Only a companion the mirror has is exposed.
	 */
	ncomp = 0;
	foreach(lc, qs_join_rows)
	{
		QsJoinRow  *jr = (QsJoinRow *) lfirst(lc);
		AttrNumber	hattno;
		AttrNumber	cattno;
		Oid			ctype;
		int32		ctypmod;
		Oid			ccoll;
		MemoryContext cxt;

		if (jr->heap != m->heap)
			continue;
		hattno = get_attnum(m->heap, jr->column);
		if (hattno <= 0 || !m->col_ok[hattno - 1] || TupleDescAttr(desc, hattno - 1)->atttypid != UUIDOID)
			continue;
		cattno = get_attnum(m->mirror, jr->companion);
		if (cattno <= 0)
			continue;
		if (!qs_mirror_att(m->mirror, cattno, &ctype, &ctypmod, &ccoll))
			continue;
		if (ctype != INT8OID)
			continue;
		appendStringInfo(&sql, ", m.%s AS %s", quote_identifier(jr->companion), quote_identifier(jr->companion));
		cxt = MemoryContextSwitchTo(qs_cache_cxt);
		{
			QsJoinExp  *je = palloc0(sizeof(QsJoinExp));

			je->attno = hattno;
			je->column = pstrdup(jr->column);
			je->domain = pstrdup(jr->domain);
			je->companion = pstrdup(jr->companion);
			joinx = lappend(joinx, je);
		}
		MemoryContextSwitchTo(cxt);
		ncomp++;
	}
	if (desc->natts == 0)
		appendStringInfoString(&sql, "NULL::int4");
	appendStringInfo(&sql, " FROM %s m",
					 quote_qualified_identifier(mnspname, mrelname));

	/*
	 * The columns and types were checked against the catalog above, so this
	 * analysis is not expected to fail; if it does anyway, the mirror is
	 * unusable and the statement that triggered the load is not disturbed.
	 */
	/*
	 * The mirror view is opened by the parse below. It is not waited for: this
	 * runs while the statement holds its heap relation's lock, and a standby's
	 * startup process that holds the view's lock while it waits for that heap
	 * lock makes a cycle (docs/40, "Lock order"). Not available now: the entry
	 * is unusable for this statement and is tried again the next time it is asked
	 * for (qs_mirror_lookup).
	 */
	if (!ConditionalLockRelationOid(m->mirror, AccessShareLock))
	{
		m->reason = "mirror relation is locked by another session (not waited for)";
		m->transient = true;
		goto out;
	}
	/*
	 * Parsed and rewritten under the subtransaction qs_build_mirror opened: an
	 * error here rolls back what it did, and comes back to qs_build_mirror to
	 * be classified.
	 */
	raw = pg_parse_query(sql.data);
	rewritten = pg_analyze_and_rewrite_fixedparams(linitial_node(RawStmt, raw), sql.data, NULL, 0, NULL);
	if (list_length(rewritten) != 1)
		elog(ERROR, "mirror view rewrites to %d statements", list_length(rewritten));
	q = linitial_node(Query, rewritten);
	if (q->commandType != CMD_SELECT || list_length(q->targetList) != Max(desc->natts, 1) + ncomp)
		elog(ERROR, "mirror view does not rewrite to a plain SELECT");
	/*
	 * The view the statement came through is an RTE_SUBQUERY with its OID. The statement is kept with no
	 * OID: the plan cache locks a relation named in a range table before it reuses a plan, and a view
	 * locked there while the heap is held is a cycle (docs/40). The view's OID stays a dependency of the plan
	 * (relationOids, through the mirror relation the registry names).
	 */
	foreach(lc, q->rtable)
	{
		RangeTblEntry *vrte = lfirst_node(RangeTblEntry, lc);

		if (vrte->rtekind == RTE_SUBQUERY && OidIsValid(vrte->relid))
		{
			vrte->relid = InvalidOid;
			vrte->relkind = 0;
		}
	}

	i = 0;
	foreach(lc, q->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (i < desc->natts && m->col_ok[i])
		{
			Form_pg_attribute att = TupleDescAttr(desc, i);

			if (exprType((Node *) tle->expr) != att->atttypid || exprTypmod((Node *) tle->expr) != att->atttypmod)
			{
				m->col_ok[i] = false;
				m->col_why[i] = "stored as a different type in the mirror";
			}
		}
		i++;
	}

	/*
	 * The companions are the last ncomp target entries, in the order they were
	 * written. Each is checked by name and type before it is believed.
	 */
	{
		int			k = 0;
		ListCell   *lj;

		foreach(lj, joinx)
		{
			QsJoinExp  *je = (QsJoinExp *) lfirst(lj);
			TargetEntry *tle;

			tle = list_nth_node(TargetEntry, q->targetList, Max(desc->natts, 1) + k);
			if (tle->resname && strcmp(tle->resname, je->companion) == 0 && exprType((Node *) tle->expr) == INT8OID)
				je->resno = tle->resno;
			k++;
		}
	}

	/*
	 * The substituted subquery reads the mirror with the mirror owner's
	 * rights, as a view would: users are not expected to hold any privilege
	 * on the mirror relation itself. What they may read is decided by the
	 * heap table's own permission entries, which stay in the routed plan.
	 */
	foreach(lc, q->rteperminfos)
	{
		RTEPermissionInfo *pi = lfirst_node(RTEPermissionInfo, lc);

		if (!OidIsValid(pi->checkAsUser))
			pi->checkAsUser = mowner;
	}
	old = MemoryContextSwitchTo(qs_cache_cxt);
	m->subquery = copyObject(q);
	m->subq_hashed = false;
	m->joins = NIL;
	foreach(lc, joinx)
	{
		QsJoinExp  *je = (QsJoinExp *) lfirst(lc);

		if (je->resno > 0)
			m->joins = lappend(m->joins, je);
	}
	MemoryContextSwitchTo(old);
	/* the mirror may have gone while its columns were read: then it is not usable, and says so */
	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(m->mirror)))
		m->reason = "mirror relation changed while it was being read";
	else
		m->usable = true;
out:
	table_close(heap, AccessShareLock);
}

/* join_domains columns: heap, column_name, domain, companion */
static void
qs_load_join_domains(Snapshot snap)
{
	Relation	rel;
	TableScanDesc scan;
	TupleTableSlot *slot;
	MemoryContext old;

	if (!OidIsValid(qs_joins_relid))
		return;
	rel = table_open(qs_joins_relid, AccessShareLock);
	if (RelationGetDescr(rel)->natts != 4)
	{
		qs_problem("join_domains: unexpected table shape");
		table_close(rel, AccessShareLock);
		return;
	}
	scan = table_beginscan(rel, snap, 0, NULL);
	slot = table_slot_create(rel, NULL);
	old = MemoryContextSwitchTo(qs_cache_cxt);
	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		bool		n1,
					n2,
					n3,
					n4;
		Oid			heap = DatumGetObjectId(slot_getattr(slot, 1, &n1));
		Name		column = DatumGetName(slot_getattr(slot, 2, &n2));
		Name		domain = DatumGetName(slot_getattr(slot, 3, &n3));
		Name		companion = DatumGetName(slot_getattr(slot, 4, &n4));
		QsJoinRow  *r;

		if (n1 || n2 || n3 || n4 || !OidIsValid(heap))
			continue;
		r = palloc(sizeof(QsJoinRow));
		r->heap = heap;
		r->column = pstrdup(NameStr(*column));
		r->domain = pstrdup(NameStr(*domain));
		r->companion = pstrdup(NameStr(*companion));
		qs_join_rows = lappend(qs_join_rows, r);
	}
	MemoryContextSwitchTo(old);
	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	table_close(rel, AccessShareLock);
}

/* mirrors columns: heap, mirror, applied_lsn, max_lag_bytes, enabled, finite_columns */
static void
qs_load_mirrors(Snapshot snap)
{
	Relation	rel = table_open(qs_mirrors_relid, AccessShareLock);
	TableScanDesc scan = table_beginscan(rel, snap, 0, NULL);
	TupleTableSlot *slot = table_slot_create(rel, NULL);
	List	   *todo = NIL;
	ListCell   *lc;

	if (RelationGetDescr(rel)->natts >= 6)
	{
		while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
		{
			bool		n1,
						n2,
						n3,
						n4,
						n5;
			Oid			heap = DatumGetObjectId(slot_getattr(slot, 1, &n1));
			Oid			mirror = DatumGetObjectId(slot_getattr(slot, 2, &n2));
			XLogRecPtr	lsn = DatumGetLSN(slot_getattr(slot, 3, &n3));
			int64		lag = DatumGetInt64(slot_getattr(slot, 4, &n4));
			bool		enabled = DatumGetBool(slot_getattr(slot, 5, &n5));
			QsMirror   *m;
			bool		found;

			if (n1 || n2 || !OidIsValid(heap))
				continue;
			m = hash_search(qs_mirror_hash, &heap, HASH_ENTER, &found);
			memset(((char *) m) + sizeof(Oid), 0, sizeof(QsMirror) - sizeof(Oid));
			m->mirror = mirror;
			m->table_lsn = n3 ? InvalidXLogRecPtr : lsn;
			m->max_lag = n4 ? -1 : lag;
			{
				bool		n6;
				Datum		d6 = slot_getattr(slot, 6, &n6);

				if (!n6)
				{
					Datum	   *elems;
					bool	   *nulls;
					int			n,
								k;
					MemoryContext old = MemoryContextSwitchTo(qs_cache_cxt);

					deconstruct_array(DatumGetArrayTypeP(d6), NAMEOID, NAMEDATALEN, false, TYPALIGN_CHAR, &elems, &nulls, &n);
					for (k = 0; k < n; k++)
						if (!nulls[k])
							m->finite_cols = lappend(m->finite_cols, pstrdup(NameStr(*DatumGetName(elems[k]))));
					MemoryContextSwitchTo(old);
				}
			}
			qs_watch(heap);
			qs_watch(mirror);
			if (n5 || !enabled)
				m->reason = "disabled in quicksilver.mirrors";
			else if (!qs_reuse_mirror(m))
				todo = lappend(todo, m);
		}
	}
	else
		qs_problem("mirrors: unexpected table shape");
	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	table_close(rel, AccessShareLock);

	/* hash entries do not move: nothing is added after this point */
	foreach(lc, todo)
		qs_build_mirror((QsMirror *) lfirst(lc));
}

/* lakes columns: alias, catalog */
static void
qs_load_lakes(Snapshot snap)
{
	Relation	rel;
	TableScanDesc scan;
	TupleTableSlot *slot;

	if (!OidIsValid(qs_lakes_relid))
		return;
	rel = table_open(qs_lakes_relid, AccessShareLock);
	if (RelationGetDescr(rel)->natts < 2)
	{
		table_close(rel, AccessShareLock);
		qs_problem("lakes: unexpected table shape");
		return;
	}
	scan = table_beginscan(rel, snap, 0, NULL);
	slot = table_slot_create(rel, NULL);
	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		bool		n1,
					n2;
		Datum		d1 = slot_getattr(slot, 1, &n1);
		Datum		d2 = slot_getattr(slot, 2, &n2);
		MemoryContext old;
		QsLake	   *lake;

		if (n1 || n2)
			continue;
		old = MemoryContextSwitchTo(qs_cache_cxt);
		lake = palloc(sizeof(QsLake));
		lake->alias = pstrdup(NameStr(*DatumGetName(d1)));
		lake->catalog = TextDatumGetCString(d2);
		qs_lakes = lappend(qs_lakes, lake);
		MemoryContextSwitchTo(old);
	}
	ExecDropSingleTupleTableSlot(slot);
	table_endscan(scan);
	table_close(rel, AccessShareLock);
}

/* ---------------------------------------------------------------- pg_duckdb, on behalf of somebody else */

static bool qs_mirror_error_ok(ErrorData *ed);

/*
 * The mirror side runs as QS_MIRROR_ROLE, and only the mirror side.
 *
 * Stock pg_duckdb gives DuckDB to superusers and to members of
 * duckdb.postgres_role, and the local file system to superusers only. The
 * confined build (bench/patches) gives a member DuckDB confined to
 * duckdb.allowed_directories, and that directory holds the files of every
 * mirrored table. DuckDB knows nothing of PostgreSQL's privileges: a role that
 * could run DuckDB statements itself would read every mirror, whatever its
 * SELECT privileges are. So no application role is a member of the duckdb
 * role. QS_MIRROR_ROLE is the one role that is: it owns the mirror relations,
 * holds no privilege on a heap table, and is made a member by the operator
 * (docs/40, "Ordinary roles"). The identity is switched to it around each call
 * into pg_duckdb and switched back before a row is returned, and on every exit
 * path, errors included (qs_elev_end, and the PG_CATCH blocks that call it).
 *
 * What runs as the switched identity is the mirror side only: the planning and
 * execution of the allowlisted mirror statement, the attachment of the lake,
 * and the conversion of the mirror's rows to the heap's types, which uses
 * built-in functions only (the allowlist holds nothing else). Every check that
 * concerns the application role is made before the switch: the heap plan's
 * privileges, the row-level security test and the allowlist walk.
 */
typedef struct QsElev
{
	bool		on;
	Oid			uid;
	int			sec;
} QsElev;

/*
 * Ordinary roles (docs/40, "Ordinary roles"). A role that is not a superuser is
 * answered from the mirror only when all of these hold:
 *
 *   - the DuckDB build is the confined one: its marker GUC
 *     duckdb.confined_file_access is on (the patch defines it; stock does not);
 *   - duckdb.allowed_directories is set, and every registered lake's catalog
 *     is inside one of its directories (qs_lakes_confined);
 *   - QS_MIRROR_ROLE exists, is a member of duckdb.postgres_role, is not a
 *     superuser, and holds none of pg_read_server_files,
 *     pg_write_server_files and pg_execute_server_program.
 *
 * The calling role's own memberships are not part of the test: it does not run
 * DuckDB, so a membership of duckdb.postgres_role that it has anyway gives it
 * nothing the mirror side would not give it. Not cached: these are a few
 * catalog lookups per statement, and a superuser flag or a membership changed
 * since the last statement is seen by the next one.
 */
static bool
qs_mirror_role_ok(char *why, size_t whylen)
{
	const char *marker = GetConfigOption("duckdb.confined_file_access", true, false);
	const char *role = GetConfigOption("duckdb.postgres_role", true, false);
	const char *dirs = GetConfigOption("duckdb.allowed_directories", true, false);
	Oid			roleoid = InvalidOid;
	Oid			mirror = InvalidOid;
	const char *reason = NULL;

	if (marker == NULL || strcmp(marker, "on") != 0)
		reason = "only superusers are routed: stock pg_duckdb gives DuckDB's local file system to superusers only";
	else if (dirs == NULL || dirs[0] == '\0')
		reason = "duckdb.allowed_directories is not set";
	else if (role == NULL || role[0] == '\0')
		reason = "duckdb.postgres_role is not set";
	else if (!OidIsValid(roleoid = get_role_oid(role, true)))
		reason = "duckdb.postgres_role names no role";
	else if (!OidIsValid(mirror = get_role_oid(QS_MIRROR_ROLE, true)))
		reason = "the mirror role " QS_MIRROR_ROLE " does not exist (CREATE EXTENSION pg_quicksilver creates it)";
	else if (!is_member_of_role(mirror, roleoid))
		reason = "the mirror role " QS_MIRROR_ROLE " is not a member of duckdb.postgres_role";
	else if (superuser_arg(mirror))
		reason = "the mirror role " QS_MIRROR_ROLE " is a superuser";
	else if (is_member_of_role(mirror, ROLE_PG_READ_SERVER_FILES) ||
			 is_member_of_role(mirror, ROLE_PG_WRITE_SERVER_FILES) ||
			 is_member_of_role(mirror, ROLE_PG_EXECUTE_SERVER_PROGRAM))
		reason = "the mirror role holds a server-file or program role, which gives unconfined access";

	strlcpy(why, reason != NULL ? reason : "", whylen);
	return reason == NULL;
}

/*
 * Is every registered lake's catalog inside one of duckdb.allowed_directories?
 * A catalog that is not on this node is not read, so it is skipped: the mirror
 * on it cannot be attached and the statement is answered from the heap. The
 * lake's data files are DuckDB's to confine, and it refuses any it may not read.
 */
static bool
qs_catalog_confined(const char *catalog, const char *dirs, bool *exists)
{
	char		lake_real[PATH_MAX];
	char	   *copy;
	char	   *tok;
	char	   *save = NULL;
	bool		inside = false;

	*exists = realpath(catalog, lake_real) != NULL;
	if (!*exists)
		return false;
	copy = pstrdup(dirs);
	for (tok = strtok_r(copy, ",", &save); tok != NULL && !inside; tok = strtok_r(NULL, ",", &save))
	{
		char		dir_real[PATH_MAX];
		size_t		n;

		while (*tok == ' ')
			tok++;
		n = strlen(tok);
		while (n > 0 && tok[n - 1] == ' ')
			tok[--n] = '\0';
		if (n == 0 || realpath(tok, dir_real) == NULL)
			continue;
		n = strlen(dir_real);
		if (strncmp(lake_real, dir_real, n) == 0 && (dir_real[n - 1] == '/' || lake_real[n] == '/'))
			inside = true;
	}
	pfree(copy);
	return inside;
}

static bool
qs_lakes_confined(char *why, size_t whylen)
{
	const char *dirs = GetConfigOption("duckdb.allowed_directories", true, false);
	ListCell   *lc;

	if (qs_lakes == NIL)
		return true;
	if (dirs == NULL || dirs[0] == '\0')
	{
		strlcpy(why, "duckdb.allowed_directories is not set", whylen);
		return false;
	}
	foreach(lc, qs_lakes)
	{
		QsLake	   *lake = (QsLake *) lfirst(lc);
		bool		exists;

		/* a catalog that is not on this node is not read (see qs_catalog_confined) */
		if (!qs_catalog_confined(lake->catalog, dirs, &exists) && exists)
		{
			strlcpy(why, "a lake's catalog is outside duckdb.allowed_directories", whylen);
			return false;
		}
	}
	return true;
}

/*
 * Switches still open in this backend, and the identity the outermost one
 * saved. An abort (of the transaction or of a subtransaction) that comes while
 * one is open restores that identity: the PG_CATCH blocks below restore on
 * every error they catch, so this only matters for a switch whose caller has
 * no handler (qs_mirror_finish), and it is the last word.
 */
static int	qs_elev_open = 0;
static Oid	qs_elev_outer_uid = InvalidOid;
static int	qs_elev_outer_sec = 0;

static inline void
qs_elev_begin(QsElev *e)
{
	Oid			mirror;

	/* a superuser's DuckDB is its own; every other role's runs as the mirror role */
	e->on = !superuser();
	if (e->on)
	{
		mirror = get_role_oid(QS_MIRROR_ROLE, true);
		if (!OidIsValid(mirror))
		{
			e->on = false;
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_OBJECT),
					 errmsg("pg_quicksilver's mirror role \"%s\" does not exist", QS_MIRROR_ROLE)));
		}
		GetUserIdAndSecContext(&e->uid, &e->sec);
		if (qs_elev_open == 0)
		{
			qs_elev_outer_uid = e->uid;
			qs_elev_outer_sec = e->sec;
		}
		qs_elev_open++;
		SetUserIdAndSecContext(mirror, e->sec | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
	}
}

static inline void
qs_elev_end(QsElev *e)
{
	if (e->on)
	{
		e->on = false;
		if (qs_elev_open > 0)
			qs_elev_open--;
		SetUserIdAndSecContext(e->uid, e->sec);
	}
}

/* Transaction or subtransaction abort: put back the identity a switch left (see qs_elev_open). */
static void
qs_elev_abort(void)
{
	if (qs_elev_open > 0)
	{
		qs_elev_open = 0;
		SetUserIdAndSecContext(qs_elev_outer_uid, qs_elev_outer_sec);
	}
}

static void
qs_subxact_cb(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg)
{
	if (event == SUBXACT_EVENT_ABORT_SUB)
		qs_elev_abort();
}

/*
 * May the mirror answer this session's statement? Superusers always, as
 * before. Any other role only when qs_mirror_role_ok and qs_lakes_confined
 * both hold (see "Ordinary roles" above); on stock pg_duckdb the first is
 * refused at once, and the statement stays on the heap, which answers it
 * exactly. `why` says which condition failed.
 */
static bool
qs_mirror_allowed(char *why, size_t whylen)
{
	if (superuser())
		return true;
	if (!qs_mirror_role_ok(why, whylen))
		return false;
	if (!qs_lakes_confined(why, whylen))
		return false;
	return true;
}

/*
 * Run one statement in this backend's DuckDB (duckdb.raw_query), as the
 * mirror role (qs_elev_begin). An error DuckDB raised is swallowed and reported as
 * false; anything else is rethrown.
 */
static bool
qs_duck_raw(const char *sql)
{
	Oid			argtypes[1] = {TEXTOID};
	Oid			fn;
	MemoryContext old = CurrentMemoryContext;
	int			save_nestlevel;
	bool		save_busy = qs_busy;
	bool		ok = true;
	QsElev		elev;

	qs_duck_error[0] = '\0';
	qs_duck_used = true;
	qs_elev_begin(&elev);
	fn = LookupFuncName(list_make2(makeString("duckdb"), makeString("raw_query")), 1, argtypes, true);
	if (!OidIsValid(fn))
	{
		qs_elev_end(&elev);
		return false;			/* pg_duckdb is not in this database */
	}
	save_nestlevel = NewGUCNestLevel();
	qs_busy = true;
	PG_TRY();
	{
		/* raw_query reports its result as a NOTICE */
		(void) set_config_option("client_min_messages", "warning", PGC_SUSET, PGC_S_SESSION,
								 GUC_ACTION_SAVE, true, 0, false);
		(void) set_config_option("log_min_messages", "warning", PGC_SUSET, PGC_S_SESSION,
								 GUC_ACTION_SAVE, true, 0, false);
		OidFunctionCall1(fn, CStringGetTextDatum(sql));
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		if (!qs_mirror_error_ok(ed))
		{
			AtEOXact_GUC(true, save_nestlevel);
			qs_busy = save_busy;
			qs_elev_end(&elev);
			qs_rethrow(ed);
		}
		strlcpy(qs_duck_error, ed->message ? ed->message : "", sizeof(qs_duck_error));
		FlushErrorState();
		FreeErrorData(ed);
		ok = false;
	}
	PG_END_TRY();
	qs_busy = save_busy;
	AtEOXact_GUC(true, save_nestlevel);
	qs_elev_end(&elev);
	return ok;
}

/*
 * Would a DuckDB transaction opened now outlive the statement? In a
 * transaction block, an implicit one (several statements in one message, a
 * pipeline) included: PostgreSQL only ends it later, and pg_duckdb only ends
 * DuckDB's when PostgreSQL does.
 */
static bool
qs_in_block(void)
{
	return IsInTransactionBlock(true);
}

/*
 * End the DuckDB transaction pg_duckdb opened for a statement of ours.
 *
 * pg_duckdb keeps one DuckDB transaction open from the first DuckDB statement
 * in a transaction block to the block's end, and while it is open it raises
 * an error from its subtransaction callback when a SAVEPOINT is taken (the
 * transaction is then aborted) or a PL/pgSQL exception block is entered (the
 * session is then lost: the error is raised where PostgreSQL cannot take
 * one). A routed read needs none of that: it has read, and holds nothing. So
 * its DuckDB transaction is ended with the statement, and what follows in the
 * block (a savepoint, a write, another routed read, which then reads a new
 * snapshot of the lake as a READ COMMITTED statement reads a new snapshot of
 * the heap) finds DuckDB idle.
 *
 * Returns false if DuckDB's transaction turns out to have been invalidated:
 * see below. `failed` says the caller already knows (DuckDB raised an error),
 * and the transaction is only rolled back.
 */
static bool
qs_duck_end(bool failed)
{
	bool		ok = !failed;

	if (qs_duck_foreign)
		return true;			/* not ours to end */

	/*
	 * Did the statement DuckDB ran last finish? pg_duckdb streams a result,
	 * and when DuckDB fails after the first rows (a value it cannot cast in
	 * row 150,000, a data file that has gone) the stream just ends: no error
	 * is raised, the rows so far look like the whole answer. (Stock pg_duckdb
	 * 1.2.0, with no router involved; errors.sql has the statement.) What
	 * DuckDB does do is invalidate its transaction, and the next statement in
	 * it is refused. So one is sent: if it is refused, the result that came
	 * before it was cut short.
	 *
	 * The probe must be a statement; COMMIT is not one. DuckDB 2.0.1 answers
	 * COMMIT in an invalidated transaction with success and rolls it back
	 * silently, so a COMMIT alone would hide the cut-short result. The probe
	 * and the COMMIT go in one call (a call costs about as much as a
	 * statement inside it), and the probe returns no rows, which keeps the
	 * NOTICE pg_duckdb writes for a result short. If that call fails, the
	 * probe is sent alone: it is refused only if the transaction is invalid,
	 * which is the cut-short case; a COMMIT that failed on a valid
	 * transaction is ignored, as it always was.
	 */
	if (!ok)
		(void) qs_duck_raw("ROLLBACK");
	else if (!qs_duck_raw("SELECT 1 WHERE false; COMMIT"))
	{
		/* the probe or the COMMIT failed: the probe alone says which */
		ok = qs_duck_raw("SELECT 1 WHERE false");
		(void) qs_duck_raw("ROLLBACK");
	}
	if (ok)
		qs_attach_open = false;
	else if (qs_attach_open)
	{
		qs_lakes_attached = false;
		qs_attach_open = false;
	}
	/* what the next statement reads is decided by its own freshness check */
	qs_xact_pinned = false;
	qs_npins = 0;
	qs_duck_used = false;	/* COMMIT or ROLLBACK went through, or DuckDB has none to end */
	return ok;
}

/*
 * Private anonymous memory of this backend, in KB: the resident pages that are not shared
 * (/proc/self/statm: resident minus shared, which holds the file-backed and shared-memory
 * pages). -1 where /proc is not there.
 */
static long
qs_anon_kb(void)
{
	FILE	   *f;
	long		size = 0,
				resident = 0,
				shared = 0;
	long		kb_per_page = sysconf(_SC_PAGESIZE) / 1024;

	f = AllocateFile("/proc/self/statm", PG_BINARY_R);
	if (f == NULL)
		return -1;
	if (fscanf(f, "%ld %ld %ld", &size, &resident, &shared) != 3)
		resident = shared = -1;
	FreeFile(f);
	if (resident < 0 || shared < 0)
		return -1;
	return (resident - shared) * kb_per_page;
}

/*
 * One DuckDB statement the router has started (qs_mirror_start), on the instance this backend has.
 * Every one counts towards quicksilver.recycle_after_statements. The memory baseline is taken at the
 * QS_RECYCLE_WARMUP-th statement after the instance was (re)created, and every QS_RECYCLE_PROBE_EVERY
 * statements after that the memory is read against quicksilver.recycle_above_mb.
 */
static void
qs_duck_count(void)
{
	qs_duck_stmts++;
	if (qs_duck_base_kb < 0 && qs_duck_stmts >= QS_RECYCLE_WARMUP)
	{
		/* the instance has warmed up: its first statements allocate most of what it starts with */
		qs_duck_base_kb = qs_anon_kb();
		return;
	}
	if (qs_recycle_after > 0 && qs_duck_stmts >= qs_recycle_after)
		qs_duck_due = true;
	if (qs_recycle_above_mb > 0 && qs_duck_base_kb >= 0 && qs_duck_stmts % QS_RECYCLE_PROBE_EVERY == 0)
	{
		long		kb = qs_anon_kb();

		if (kb >= 0 && kb - qs_duck_base_kb > (long) qs_recycle_above_mb * 1024)
			qs_duck_due = true;
	}
}

/*
 * The procedure duckdb.recycle_ddb(). It is a procedure, which LookupFuncName does not find (it
 * returned InvalidOid, so the recycle that qs_duck_dirty asks for never ran before this change):
 * resolved the way CALL resolves it.
 */
static Oid
qs_recycle_proc(void)
{
	ObjectWithArgs *owa = makeNode(ObjectWithArgs);

	owa->objname = list_make2(makeString("duckdb"), makeString("recycle_ddb"));
	owa->objargs = NIL;
	owa->args_unspecified = false;
	return LookupFuncWithArgs(OBJECT_PROCEDURE, owa, true);
}

/*
 * Replace this backend's DuckDB instance: pg_duckdb's duckdb.recycle_ddb() drops its database and
 * connection, and the next routed statement starts a new one and attaches the lakes again (the
 * state below is reset so that it does). Called only from qs_recycle_point. pg_duckdb refuses the
 * call where it is not a top-level statement or is in a transaction block; a refusal is caught,
 * logged once at DEBUG1, and leaves the instance due: the next top-level SELECT tries again. The
 * call runs as the mirror role where that is not a superuser, as every DuckDB call of ours does
 * (qs_elev_begin), so that pg_duckdb accepts it; it grants nothing a role did not have.
 *
 * Returns true if the instance was recycled.
 */
static bool
qs_duck_recycle(void)
{
	Oid			fn = InvalidOid;
	QsElev		elev;
	bool		save_busy = qs_busy;
	volatile bool done = false;
	MemoryContext old = CurrentMemoryContext;

	elev.on = false;
	qs_busy = true;
	PG_TRY();
	{
		qs_elev_begin(&elev);
		fn = qs_recycle_proc();
		if (OidIsValid(fn))
		{
			OidFunctionCall0(fn);
			done = true;
		}
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		FlushErrorState();
		if (!qs_recycle_refused_logged)
		{
			qs_recycle_refused_logged = true;
			elog(DEBUG1, "pg_quicksilver: DuckDB instance not recycled at this statement: %s",
				 ed->message ? ed->message : "unknown error");
		}
		FreeErrorData(ed);
	}
	PG_END_TRY();
	qs_elev_end(&elev);
	qs_busy = save_busy;
	if (!done)
		return false;

	qs_duck_dirty = false;
	qs_duck_due = false;
	qs_duck_stmts = 0;
	qs_duck_base_kb = -1;
#ifdef __GLIBC__
	/* the freed instance is free heap; give what can be given back to the OS */
	(void) malloc_trim(0);
#endif
	qs_lakes_attached = false;
	qs_attach_open = false;
	qs_attach_retry_at = 0;
	qs_recycles_total++;
	return true;
}

/*
 * The start of a statement being planned, before our planner hook has handed it to pg_duckdb's
 * (which marks the statement as not top-level, and then pg_duckdb refuses a recycle). A recycle
 * happens here only for a SELECT that might run DuckDB, when nothing of DuckDB's is in use: no
 * statement of this extension or of an identity switch is on the stack, no routed mirror node is
 * live, DuckDB holds no transaction of this session's, and the statement is not in a transaction
 * block (which is also what pg_duckdb requires of its procedure).
 */
static void
qs_recycle_point(CmdType cmd)
{
	if (!qs_duck_dirty && !qs_duck_due)
		return;
	if (cmd != CMD_SELECT || qs_busy || qs_in_ext > 0 || qs_elev_open > 0 ||
		qs_mirror_live > 0 || qs_duck_used || qs_duck_foreign || IsInParallelMode() ||
		!IsTransactionState() || IsInTransactionBlock(true))
		return;
	(void) qs_duck_recycle();
}

/* quicksilver.duck_recycles(): recycles of this backend's DuckDB instance, by the router (qs_duck_recycle) */
Datum
qs_duck_recycles(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT64(qs_recycles_total);
}

/*
 * Attach every registered lake whose catalog file is on this node, in this
 * backend's DuckDB. Idempotent (ATTACH IF NOT EXISTS, READ_ONLY) and never an
 * error: a lake that cannot be attached leaves its mirror relations
 * unplannable, which is "heap". Returns how many lakes are attached, or -1 if
 * one of them is not. The caller has established that this session may be
 * given the mirror (qs_mirror_allowed).
 */
static int
qs_attach_lakes(bool force)
{
	ListCell   *lc;
	int			n = 0;
	bool		failed = false;
	bool		refused = false;
	bool		present = false;	/* a catalog this node has, that did not attach */
	StringInfoData why;
	const char *dirs = GetConfigOption("duckdb.allowed_directories", true, false);

	if (qs_lakes == NIL)
		return 0;
	if (qs_lakes_attached && !force)
		return list_length(qs_lakes);
	if (!force && qs_attach_retry_at != 0 && GetCurrentTimestamp() < qs_attach_retry_at)
		return -1;
	initStringInfo(&why);
	foreach(lc, qs_lakes)
	{
		QsLake	   *lake = (QsLake *) lfirst(lc);
		struct stat sb;
		StringInfoData sql;
		bool		exists;

		if (stat(lake->catalog, &sb) != 0)
		{
			/* no mirror on this node (the primary), or not yet: asked about again, not every time */
			failed = true;
			if (why.len == 0)
				appendStringInfo(&why, "lake \"%s\": catalog %s is not on this node", lake->alias, lake->catalog);
			continue;
		}
		if (dirs != NULL && dirs[0] != '\0' && !qs_catalog_confined(lake->catalog, dirs, &exists))
		{
			/*
			 * The copied configuration of a promoted or re-based node names the
			 * directory of the node it came from. The catalog is on this node,
			 * but DuckDB may not read it.
			 */
			failed = present = true;
			resetStringInfo(&why);
			appendStringInfo(&why, "lake \"%s\": catalog %s is outside duckdb.allowed_directories (%s) on this node",
							 lake->alias, lake->catalog, dirs);
			continue;
		}
		initStringInfo(&sql);
		appendStringInfo(&sql, "ATTACH IF NOT EXISTS %s AS %s (READ_ONLY)",
						 quote_literal_cstr(psprintf("ducklake:sqlite:%s", lake->catalog)),
						 quote_identifier(lake->alias));
		if (qs_duck_raw(sql.data))
			n++;
		else
		{
			failed = refused = present = true;
			resetStringInfo(&why);
			appendStringInfo(&why, "lake \"%s\": DuckDB refused to attach %s: %s", lake->alias, lake->catalog,
							 qs_duck_error[0] ? qs_duck_error : "no message");
		}
	}
	qs_lakes_attached = !failed;
	if (!failed)
		qs_lakes_fp_attached = qs_lakes_digest();
	if (n > 0)
		qs_attach_open = true;
	if (failed)
		strlcpy(qs_attach_problem, why.data, sizeof(qs_attach_problem));
	else
	{
		qs_attach_problem[0] = '\0';
		qs_attach_warned = false;
	}
	/*
	 * Once per backend, and only for a catalog that is here: a standby without
	 * a lake yet, or a primary, is what "not on this node" means, and says
	 * nothing about a mistake.
	 */
	if (present && !qs_attach_warned)
	{
		qs_attach_warned = true;
		ereport(WARNING,
				(errmsg("pg_quicksilver: routing to the mirror is off in this session: %s", qs_attach_problem),
				 errhint("Set duckdb.allowed_directories on this node to the directory that holds the lake's catalog, "
						 "or see quicksilver.last_decision().")));
	}
	/* a lake that is not there is asked about again, but not by every statement */
	/*
	 * ... and one DuckDB refused is not going to be accepted a few seconds
	 * later, and the refusal itself can take seconds.
	 */
	qs_attach_retry_at = failed ? TimestampTzPlusMilliseconds(GetCurrentTimestamp(), refused ? 300000 : 5000) : 0;
	pfree(why.data);
	return failed ? -1 : n;
}

static Oid
qs_own_table(Oid nsp, Oid ext, const char *name)
{
	Oid			relid = get_relname_relid(name, nsp);

	/* only the tables CREATE EXTENSION made: a look-alike schema is not obeyed */
	if (!OidIsValid(relid) || getExtensionOfObject(RelationRelationId, relid) != ext)
		return InvalidOid;
	return relid;
}

/*
 * The installed extension is not the version this library expects (an upgrade that has not been
 * run, or one that ran on another release's library). The registry still loads and every
 * answer is still the heap's or a proven one: an allowlist row or an object this library needs
 * is missing, not wrong. So this is a problem for allowlist_problems() and one WARNING per
 * backend, and nothing is refused.
 */
static void
qs_check_sql_version(Oid ext)
{
	HeapTuple	tup = SearchSysCache1(EXTENSIONOID, ObjectIdGetDatum(ext));
	bool		isnull = true;
	char	   *have = NULL;

	if (!HeapTupleIsValid(tup))
		return;
	have = TextDatumGetCString(SysCacheGetAttr(EXTENSIONOID, tup, Anum_pg_extension_extversion, &isnull));
	ReleaseSysCache(tup);
	if (isnull || strcmp(have, QS_SQL_VERSION) == 0)
		return;
	qs_problem("extension SQL is %s, this library is %s: run ALTER EXTENSION pg_quicksilver UPDATE "
			   "(until then the constructs of the newer allowlist stay on the heap)", have, QS_SQL_VERSION);
	if (!qs_version_warned)
	{
		qs_version_warned = true;
		ereport(WARNING,
				(errmsg("pg_quicksilver: the extension SQL is version %s but this library expects %s", have, QS_SQL_VERSION),
				 errhint("Run ALTER EXTENSION pg_quicksilver UPDATE. Until then the constructs it adds stay on the heap.")));
	}
}

/*
 * Make the registry and the allowlist current. Called only at entry points,
 * where nothing holds a pointer into the cache: an invalidation only clears
 * the flag, the memory is replaced here.
 */
static void qs_load_registry(void);

/* ---------------------------------------------------------------- what a decision depends on */

/*
 * A cache invalidation says that the registry may have changed; it does not say that it did. The
 * registry is then loaded again, and a decision is moved only when what it depends on is different
 * (qs_decision_moved). What a decision depends on is a digest of its mirror entries (the heap and the
 * mirror OIDs, whether the entry is usable and why not, the columns, the mirror's statement with the
 * view it came through, the lag bound, the companions of the join domains) and a digest of the rest of
 * the registry (the allowlist, the features and timezones, the join domains, the lakes, the registry
 * tables). The applied LSN is left out: the trigger on quicksilver.mirrors does not treat its update as
 * a change, and freshness reads it where it is needed.
 *
 * The digests are sums of per-entry hashes, so the order the rows come in does not matter.
 */
#define QS_FP_INIT UINT64CONST(14695981039346656037)

static uint64
qs_fp_bytes(uint64 h, const void *p, size_t n)
{
	const unsigned char *c = (const unsigned char *) p;

	while (n-- > 0)
	{
		h ^= *c++;
		h *= UINT64CONST(1099511628211);
	}
	return h;
}

static uint64
qs_fp_str(uint64 h, const char *s)
{
	unsigned char present = (s != NULL);

	h = qs_fp_bytes(h, &present, 1);
	if (s != NULL)
		h = qs_fp_bytes(h, s, strlen(s) + 1);
	return h;
}

static uint64 qs_fp_mirror_calc(QsMirror *m);

/*
 * The fingerprint of a mirror entry, computed once for the entry as it is built (fp_valid). It is
 * O(the entry's width), and every decision compares the digests of the entries it read twice: a
 * fingerprint per decision made a thousand-column table cost O(width) each time.
 */
static uint64
qs_fp_mirror(QsMirror *m)
{
	if (!m->fp_valid)
	{
		m->fp = qs_fp_mirror_calc(m);
		m->fp_valid = true;
	}
	return m->fp;
}

static uint64
qs_fp_mirror_calc(QsMirror *m)
{
	uint64		h = QS_FP_INIT;
	ListCell   *lc;
	int			i;

	qs_work.fp_columns += m->natts;

	h = qs_fp_bytes(h, &m->heap, sizeof(Oid));
	h = qs_fp_bytes(h, &m->mirror, sizeof(Oid));
	h = qs_fp_bytes(h, &m->usable, sizeof(bool));
	h = qs_fp_bytes(h, &m->rls, sizeof(bool));
	h = qs_fp_bytes(h, &m->natts, sizeof(int));
	h = qs_fp_bytes(h, &m->max_lag, sizeof(int64));
	h = qs_fp_str(h, m->reason);
	for (i = 0; m->col_ok != NULL && i < m->natts; i++)
	{
		h = qs_fp_bytes(h, &m->col_ok[i], sizeof(bool));
		h = qs_fp_str(h, m->col_why[i]);
	}
	foreach(lc, m->finite_cols)
		h = qs_fp_str(h, (const char *) lfirst(lc));
	foreach(lc, m->joins)
	{
		QsJoinExp  *je = (QsJoinExp *) lfirst(lc);

		h = qs_fp_bytes(h, &je->attno, sizeof(AttrNumber));
		h = qs_fp_bytes(h, &je->resno, sizeof(AttrNumber));
		h = qs_fp_str(h, je->column);
		h = qs_fp_str(h, je->domain);
		h = qs_fp_str(h, je->companion);
	}
	if (m->subquery != NULL)
	{
		/*
		 * The subquery is the entry's own copy, fixed when the entry is built, and serializing it is
		 * O(its width) on every decision: a wide table (a thousand columns after a DDL storm) made
		 * each routed statement cost hundreds of milliseconds in an assert build. Hashed once.
		 */
		if (!m->subq_hashed)
		{
			char	   *s = nodeToString(m->subquery);

			qs_work.nodes_serialized++;

			m->subq_hash = qs_fp_str(QS_FP_INIT, s);
			m->subq_hashed = true;
			pfree(s);
		}
		h = qs_fp_bytes(h, &m->subq_hash, sizeof(uint64));
	}
	else
		h = qs_fp_str(h, NULL);
	return h;
}

/* the digest of the mirror entries a decision read */
static uint64
qs_mirrors_digest(List *mirrors)
{
	uint64		sum = (uint64) list_length(mirrors);
	ListCell   *lc;

	foreach(lc, mirrors)
		sum += qs_fp_mirror((QsMirror *) lfirst(lc));
	return sum;
}

/*
 * The digest of what every mirror entry is built from besides its own registry row: the registry
 * tables, the allowlist (with what its names resolve to), the features, and the join domains. Lakes
 * are not in it: they do not change a mirror's statement.
 */
static uint64
qs_mirror_key_now(void)
{
	uint64		sum = 0;
	HASH_SEQ_STATUS seq;
	ListCell   *lc;

	if (!qs_installed)
		return 0;
	{
		uint64		h = QS_FP_INIT;

		h = qs_fp_bytes(h, &qs_mirrors_relid, sizeof(Oid));
		h = qs_fp_bytes(h, &qs_allowlist_relid, sizeof(Oid));
		h = qs_fp_bytes(h, &qs_lakes_relid, sizeof(Oid));
		h = qs_fp_bytes(h, &qs_joins_relid, sizeof(Oid));
		sum += h;
	}
	if (qs_allow_hash != NULL)
	{
		QsAllowEntry *e;

		hash_seq_init(&seq, qs_allow_hash);
		while ((e = hash_seq_search(&seq)) != NULL)
		{
			uint64		h = QS_FP_INIT;

			h = qs_fp_bytes(h, &e->key.kind, sizeof(int32));
			h = qs_fp_bytes(h, &e->key.oid, sizeof(Oid));
			h = qs_fp_bytes(h, &e->key.oid2, sizeof(Oid));
			h = qs_fp_bytes(h, &e->coll, sizeof(int32));
			h = qs_fp_bytes(h, &e->need_typmod, sizeof(bool));
			h = qs_fp_bytes(h, &e->finite, sizeof(bool));
			h = qs_fp_bytes(h, &e->io, sizeof(bool));
			h = qs_fp_bytes(h, &e->cmp, sizeof(bool));
			h = qs_fp_bytes(h, &e->cmp_only, sizeof(bool));
			h = qs_fp_bytes(h, &e->errors, sizeof(bool));
			h = qs_fp_bytes(h, &e->zone, sizeof(bool));
			h = qs_fp_bytes(h, &e->bucket, sizeof(bool));
			h = qs_fp_bytes(h, &e->constpos, sizeof(bool));
			h = qs_fp_bytes(h, &e->zone_cast, sizeof(bool));
			sum += h;
		}
	}
	if (qs_name_hash != NULL)
	{
		QsNameEntry *n;

		hash_seq_init(&seq, qs_name_hash);
		while ((n = hash_seq_search(&seq)) != NULL)
			sum += qs_fp_str(QS_FP_INIT, n->name);
	}
	foreach(lc, qs_join_rows)
	{
		QsJoinRow  *jr = (QsJoinRow *) lfirst(lc);
		uint64		h = QS_FP_INIT;

		h = qs_fp_bytes(h, &jr->heap, sizeof(Oid));
		h = qs_fp_str(h, jr->column);
		h = qs_fp_str(h, jr->domain);
		h = qs_fp_str(h, jr->companion);
		sum += h;
	}
	return sum;
}

/* the digest of the lakes: which catalogs DuckDB has attached for this session */
static uint64
qs_lakes_digest(void)
{
	uint64		sum = 0;
	ListCell   *lc;

	foreach(lc, qs_lakes)
	{
		QsLake	   *lk = (QsLake *) lfirst(lc);
		uint64		h = QS_FP_INIT;

		h = qs_fp_str(h, lk->alias);
		h = qs_fp_str(h, lk->catalog);
		sum += h;
	}
	return sum;
}

/* the digest of the whole registry, the lakes included: what a decision depends on (qs_decision_moved) */
static uint64
qs_registry_digest(void)
{
	uint64		sum = qs_mirror_key_now();
	ListCell   *lc;

	foreach(lc, qs_lakes)
	{
		QsLake	   *lk = (QsLake *) lfirst(lc);
		uint64		h = QS_FP_INIT;

		h = qs_fp_str(h, lk->alias);
		h = qs_fp_str(h, lk->catalog);
		sum += h;
	}
	return sum;
}

/* a deep copy of a built mirror entry into the generation being loaded: nothing is shared with the old one */
static void
qs_copy_mirror(QsMirror *dst, QsMirror *src)
{
	MemoryContext old = MemoryContextSwitchTo(qs_cache_cxt);
	ListCell   *lc;
	int			i;

	dst->usable = src->usable;
	dst->transient = src->transient;
	dst->rls = src->rls;
	dst->reason = src->reason ? pstrdup(src->reason) : NULL;
	dst->heapname = src->heapname ? pstrdup(src->heapname) : NULL;
	dst->natts = src->natts;
	dst->col_ok = palloc0(sizeof(bool) * Max(src->natts, 1));
	dst->col_why = palloc0(sizeof(char *) * Max(src->natts, 1));
	for (i = 0; i < src->natts; i++)
	{
		dst->col_ok[i] = src->col_ok[i];
		dst->col_why[i] = src->col_why[i] ? pstrdup(src->col_why[i]) : NULL;
	}
	dst->finite_cols = NIL;
	foreach(lc, src->finite_cols)
		dst->finite_cols = lappend(dst->finite_cols, pstrdup((char *) lfirst(lc)));
	dst->joins = NIL;
	foreach(lc, src->joins)
	{
		QsJoinExp  *je = (QsJoinExp *) lfirst(lc);
		QsJoinExp  *c = palloc0(sizeof(QsJoinExp));

		c->attno = je->attno;
		c->resno = je->resno;
		c->column = pstrdup(je->column);
		c->domain = pstrdup(je->domain);
		c->companion = pstrdup(je->companion);
		dst->joins = lappend(dst->joins, c);
	}
	dst->subquery = src->subquery ? copyObject(src->subquery) : NULL;
	/* the same subquery text, so the same hashes: what was computed for the source is not computed again */
	dst->subq_hashed = src->subq_hashed;
	dst->subq_hash = src->subq_hash;
	dst->fp_valid = src->fp_valid;
	dst->fp = src->fp;
	dst->key = src->key;
	dst->epoch = src->epoch;
	MemoryContextSwitchTo(old);
}

static bool
qs_same_names(List *a, List *b)
{
	ListCell   *la,
			   *lb;

	if (list_length(a) != list_length(b))
		return false;
	forboth(la, a, lb, b)
		if (strcmp((char *) lfirst(la), (char *) lfirst(lb)) != 0)
			return false;
	return true;
}

/*
 * Keeps the entry of the generation being replaced for this mirror row, if it is still what the row
 * and the registry say: built under the same key, no watched relation changed since, the same mirror
 * relation, lag bound and finite columns. Nothing is read from the catalogs for it then, so an
 * invalidation that changed none of this costs no build (and no subtransaction, which DuckDB
 * forbids while it holds a transaction of this session's).
 */
static bool
qs_reuse_mirror(QsMirror *m)
{
	QsMirror   *o;

	if (qs_prev_mirror_hash == NULL)
		return false;
	o = hash_search(qs_prev_mirror_hash, &m->heap, HASH_FIND, NULL);
	if (o == NULL || !o->usable || o->mirror != m->mirror || o->key != qs_mirror_key_cur ||
		o->epoch != qs_relcache_epoch || o->max_lag != m->max_lag ||
		!qs_same_names(o->finite_cols, m->finite_cols))
		return false;
	qs_copy_mirror(m, o);
	return true;
}

/*
 * The registry tables are read without waiting for them: a replay on a standby can hold one (a DDL
 * that changed the registry), and a reader that waits for it while holding its heap relation is one
 * side of a cycle. Locked here once, for the transaction, so the reads that follow find them held.
 */
static bool
qs_registry_lockable(void)
{
	Oid			rels[6] = {qs_mirrors_relid, qs_allowlist_relid, qs_lakes_relid, qs_joins_relid,
						   qs_allowover_relid, qs_deleted_relid};
	int			i;

	for (i = 0; i < 6; i++)
		if (OidIsValid(rels[i]) && !ConditionalLockRelationOid(rels[i], AccessShareLock))
			return false;
	return true;
}

/*
 * Deletes the retired generations of the registry when no caller can hold a pointer into one: no
 * planner call is on the stack (qs_pinned), no load, no decision (qs_busy). Called at the entry of
 * every planning, and at the end of a transaction.
 *
 * Why this is enough, and why qs_in_ext is not the test: a pointer into a generation is only ever
 * held by the planner (qs_planner_impl, the decision and the heap planning it calls), by a load, or
 * by a decision; the executor, the utility and SQL-callable hooks look registry state up again by
 * OID and copy what they keep (docs/40, "A crash in the registry load"). A DO block or a function
 * that loops runs its statements one after another, so the planner is not on the stack between
 * them, and the generations each change retires are freed by the next statement instead of by the
 * end of the block.
 */
static void
qs_retire_sweep(void)
{
	ListCell   *lc;

	if (qs_retired == NIL || qs_pinned > 0 || qs_busy || qs_loading)
		return;
	foreach(lc, qs_retired)
		MemoryContextDelete((MemoryContext) lfirst(lc));
	list_free(qs_retired);
	qs_retired = NIL;
}

/*
 * Make the registry and the allowlist current. A load replaces the registry in a new memory
 * context; nothing is freed here that the caller might still point into. A call made while a load
 * runs does nothing (the load is not re-entered).
 */
static void
qs_ensure_loaded(void)
{
	if (qs_cache_valid)
		return;
	/* only a caller that holds no registry pointer gets here during a load, and none may ask it */
	if (qs_loading)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("quicksilver: the registry is being loaded and cannot be read by this call")));
	qs_loading = true;
	PG_TRY();
	{
		qs_load_registry();
	}
	PG_FINALLY();
	{
		qs_loading = false;
	}
	PG_END_TRY();
}

static void
qs_load_registry(void)
{
	HASHCTL		ctl;
	Oid			nsp,
				ext;
	Snapshot	snap;
	int			save_nestlevel;
	bool		save_busy = qs_busy;
	Oid			save_userid;
	int			save_sec_context;
	bool		keep_attached;
	uint64		keep_lakes_fp;


	if (qs_watch_hash == NULL)
	{
		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(QsWatch);
		ctl.hcxt = TopMemoryContext;
		qs_watch_hash = hash_create("quicksilver watch", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(uint64);
		ctl.entrysize = sizeof(QsDecisionCache);
		ctl.hcxt = TopMemoryContext;
		qs_decision_hash = hash_create("quicksilver decisions", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	else
	{
		HASH_SEQ_STATUS seq;
		QsWatch    *w;

		hash_seq_init(&seq, qs_watch_hash);
		while ((w = hash_seq_search(&seq)) != NULL)
			hash_search(qs_watch_hash, &w->relid, HASH_REMOVE, NULL);
	}

	qs_prev_mirror_hash = qs_mirror_hash;	/* read by qs_reuse_mirror, while this load runs */
	qs_mirror_hash = qs_allow_hash = qs_name_hash = NULL;
	qs_load_problems = NIL;
	qs_installed = false;
	qs_registry_fp = 0;
	qs_registry_blocked = false;
	qs_mirrors_relid = qs_allowlist_relid = qs_lakes_relid = InvalidOid;
	qs_joins_relid = InvalidOid;
	qs_allowover_relid = qs_deleted_relid = InvalidOid;
	qs_join_rows = NIL;
	qs_lakes = NIL;
	keep_attached = qs_lakes_attached;
	keep_lakes_fp = qs_lakes_fp_attached;
	qs_lakes_attached = false;
	/*
	 * A new generation of the registry, in a new context. The previous one is retired, not reset:
	 * a caller that still holds a pointer into it (taken before a call that can process
	 * invalidations) reads valid memory until qs_retire_sweep finds nothing of this extension running.
	 */
	if (qs_cache_cxt)
	{
		MemoryContext prev = MemoryContextSwitchTo(TopMemoryContext);

		qs_retired = lappend(qs_retired, qs_cache_cxt);
		MemoryContextSwitchTo(prev);
	}
	qs_cache_cxt = AllocSetContextCreate(TopMemoryContext, "quicksilver cache", ALLOCSET_DEFAULT_SIZES);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(Oid);
	ctl.entrysize = sizeof(QsMirror);
	ctl.hcxt = qs_cache_cxt;
	qs_mirror_hash = hash_create("quicksilver mirrors", 32, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(QsAllowKey);
	ctl.entrysize = sizeof(QsAllowEntry);
	ctl.hcxt = qs_cache_cxt;
	qs_allow_hash = hash_create("quicksilver allowlist", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(((QsNameEntry *) 0)->name);
	ctl.entrysize = sizeof(QsNameEntry);
	ctl.hcxt = qs_cache_cxt;
	qs_name_hash = hash_create("quicksilver features", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	/* set first: an invalidation arriving during the load clears it again */
	qs_cache_valid = true;
	qs_generation++;
	qs_load_count++;

	nsp = get_namespace_oid(QS_SCHEMA, true);
	ext = get_extension_oid(QS_EXTENSION, true);
	if (!OidIsValid(nsp) || !OidIsValid(ext))
		return;
	qs_mirrors_relid = qs_own_table(nsp, ext, "mirrors");
	qs_allowlist_relid = qs_own_table(nsp, ext, "allowlist");
	if (!OidIsValid(qs_mirrors_relid) || !OidIsValid(qs_allowlist_relid))
		return;
	qs_installed = true;
	qs_check_sql_version(ext);
	qs_lakes_relid = qs_own_table(nsp, ext, "lakes");
	/* optional: an extension without it simply has no join rewrites */
	qs_joins_relid = qs_own_table(nsp, ext, "join_domains");
	qs_allowover_relid = qs_own_table(nsp, ext, "allowlist_override");
	qs_deleted_relid = qs_own_table(nsp, ext, "allowlist_deleted");
	/*
	 * Not waited for (qs_registry_lockable). A load that cannot have the tables leaves the registry
	 * not installed and the cache invalid: the statement is the heap's, and the next one loads again.
	 */
	if (!qs_registry_lockable())
	{
		qs_registry_blocked = true;
		qs_installed = false;
		qs_cache_valid = false;
		return;
	}

	/*
	 * Names in the allowlist are resolved with pg_catalog alone on the path,
	 * so the session's search_path cannot make "=(text,text)" mean something
	 * else. The resolved identity is the OID; the spelling is forgotten.
	 */
	/*
	 * And as the bootstrap superuser: the registry is the administrator's
	 * statement of what mirrors what, and reading it must not depend on what
	 * the session's user may look up (they hold no privilege on the mirror
	 * relations or their schemas, by design). Nothing of the user's runs
	 * here: the analysed text is a column list this code wrote.
	 */
	qs_busy = true;
	save_nestlevel = NewGUCNestLevel();
	GetUserIdAndSecContext(&save_userid, &save_sec_context);
	PG_TRY();
	{
		SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID,
							   save_sec_context | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
		(void) set_config_option("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION,
								 GUC_ACTION_SAVE, true, 0, false);
		snap = RegisterSnapshot(GetLatestSnapshot());
		qs_load_allowlist(snap);
		qs_load_join_domains(snap);		/* before the mirrors: qs_build_mirror exposes their companions */
		qs_mirror_key_cur = qs_mirror_key_now();
		qs_load_mirrors(snap);
		qs_load_lakes(snap);
		UnregisterSnapshot(snap);
		qs_registry_fp = qs_registry_digest();
		/* the same lakes, attached: still attached (a load says nothing about DuckDB's session) */
		qs_lakes_attached = keep_attached && qs_lakes != NIL && qs_lakes_digest() == keep_lakes_fp;
	}
	PG_FINALLY();
	{
		qs_prev_mirror_hash = NULL;
		AtEOXact_GUC(true, save_nestlevel);
		SetUserIdAndSecContext(save_userid, save_sec_context);
		qs_busy = save_busy;
	}
	PG_END_TRY();
}

static QsMirror *
qs_mirror_lookup(Oid relid)
{
	QsMirror   *m;

	if (!qs_mirror_hash)
		return NULL;
	m = hash_search(qs_mirror_hash, &relid, HASH_FIND, NULL);
	/*
	 * An entry that could not be locked when the registry was read is built
	 * now, and only if both relations can be locked now, without waiting (see
	 * qs_build_mirror): until then the statement is the heap's.
	 */
	if (m != NULL && m->transient && ConditionalLockRelationOid(m->heap, AccessShareLock) &&
		ConditionalLockRelationOid(m->mirror, AccessShareLock))
	{
		m->transient = false;
		m->reason = NULL;
		qs_build_mirror(m);
	}
	return m;
}

/*
 * A decision looks at the registry again where something may have invalidated it: after a call that
 * processes invalidations, and after the lakes were attached. An invalidation is a reason to look, so
 * the registry is loaded again if it was invalidated, and the decision is made again only when what it
 * depends on differs (qs_registry_digest, qs_mirrors_digest over the entries it read). Otherwise its
 * mirror entries are looked up again in the generation now in force: nothing used after this points
 * into a retired one. Returns true when the decision has to be made again.
 */
static bool
qs_decision_moved(uint64 reg0, uint64 mir0, List *mirrors)
{
	ListCell   *lc;

	if (!qs_cache_valid)
		qs_ensure_loaded();
	if (!qs_installed || qs_registry_fp != reg0)
		return true;
	foreach(lc, mirrors)
	{
		QsMirror   *n = qs_mirror_lookup(((QsMirror *) lfirst(lc))->heap);

		if (n == NULL || !n->usable)
			return true;
		lfirst(lc) = n;
	}
	return qs_mirrors_digest(mirrors) != mir0;
}

static QsAllowEntry *
qs_allow_lookup(QsAllowKind kind, Oid oid, Oid oid2)
{
	QsAllowKey	key;

	memset(&key, 0, sizeof(key));
	key.kind = kind;
	key.oid = oid;
	key.oid2 = oid2;
	return hash_search(qs_allow_hash, &key, HASH_FIND, NULL);
}

static bool
qs_name_allowed(const char *kind, const char *ident)
{
	char		name[64];

	memset(name, 0, sizeof(name));
	snprintf(name, sizeof(name), "%s:%s", kind, ident);
	return hash_search(qs_name_hash, name, HASH_FIND, NULL) != NULL;
}

/* ================================================================ the safety walk */

static bool qs_expr_walker(Node *node, void *context);
static void qs_walk_query(Query *q, QsWalk *w);
static bool qs_must_rethrow(int sqlerrcode);
static bool qs_mirror_error_ok(ErrorData *ed);

static void
qs_need(QsWalk *w, const char *kind, const char *ident)
{
	if (!qs_name_allowed(kind, ident))
		qs_add(w, kind, ident, NULL);
}

static char *
qs_type_name(Oid typid)
{
	return format_type_extended(typid, -1, FORMAT_TYPE_FORCE_QUALIFY | FORMAT_TYPE_ALLOW_INVALID);
}

static void
qs_check_type(QsWalk *w, Oid typid, const char *where)
{
	if (!qs_allow_lookup(QA_TYPE, typid, InvalidOid))
		qs_add(w, "type", qs_type_name(typid), where);
}

static void
qs_check_coll(QsWalk *w, QsAllowEntry *e, Oid collid, const char *what)
{
	bool		ok;
	const char *need;

	switch (e->coll)
	{
		case QC_ANY:
			return;
		case QC_DETERMINISTIC:
			ok = !OidIsValid(collid) || get_collation_isdeterministic(collid);
			need = "needs a deterministic collation";
			break;
		case QC_C:
			ok = OidIsValid(collid) && lc_collate_is_c(collid);
			need = "byte order is the mirror's only order: needs the C collation";
			break;
		default:
			ok = !OidIsValid(collid);
			need = "entry does not cover collatable input";
			break;
	}
	if (!ok)
	{
		char	   *cn = OidIsValid(collid) ? get_collation_name(collid) : NULL;

		qs_add(w, "collation", psprintf("%s under %s", what, cn ? cn : "no collation"), need);
	}
}

static void
qs_check_oper(QsWalk *w, Oid opno, Oid collid)
{
	QsAllowEntry *e = qs_allow_lookup(QA_OPER, opno, InvalidOid);
	char	   *name = format_operator_extended(opno, FORMAT_OPERATOR_FORCE_QUALIFY | FORMAT_OPERATOR_INVALID_AS_NULL);

	if (name == NULL)
		name = psprintf("operator %u", opno);
	if (!e)
		qs_add(w, "operator", name, NULL);
	else
	{
		qs_check_coll(w, e, collid, name);

		/*
		 * i + 1 raises "integer out of range" in PostgreSQL. DuckDB raises it
		 * too when it evaluates i + 1, but its optimizer need not: it turns
		 * (i + 1 > 0) into (i > -1) and sum(i + 1) into sum(i) + count(i).
		 * Where the heap would have failed, the mirror then answers.
		 */
		if (e->errors && !qs_tolerate_lost_errors)
			qs_add(w, "operator", name,
				   "PostgreSQL can raise an error here that the mirror's optimizer may skip; quicksilver.tolerate_lost_errors");
	}
}

static void
qs_check_func(QsWalk *w, QsAllowKind kind, Oid funcid, Oid collid)
{
	QsAllowEntry *e = qs_allow_lookup(kind, funcid, InvalidOid);
	char	   *name = format_procedure_extended(funcid, FORMAT_PROC_FORCE_QUALIFY | FORMAT_PROC_INVALID_AS_NULL);

	if (name == NULL)
		name = psprintf("function %u", funcid);
	if (!e)
		qs_add(w, kind == QA_FUNC ? "function" : kind == QA_AGG ? "aggregate" : "window", name, NULL);
	else
		qs_check_coll(w, e, collid, name);
}

/*
 * substring(text, start[, length]) with the positions as constants: the start at least 1, the length
 * at least 0. Outside that, PostgreSQL counts back from the start (a start of 0 or less takes a
 * part of the string before its first character) and DuckDB does not, so a position that is not a
 * constant in that range stays on the heap.
 */
static void
qs_check_positions(QsWalk *w, FuncExpr *f, const char *name)
{
	ListCell   *la;
	int			i = 0;

	foreach(la, f->args)
	{
		Node	   *arg = (Node *) lfirst(la);
		int32		least;

		i++;
		if (i == 1)
			continue;
		least = i == 2 ? 1 : 0;
		if (!IsA(arg, Const) || ((Const *) arg)->constisnull || ((Const *) arg)->consttype != INT4OID ||
			DatumGetInt32(((Const *) arg)->constvalue) < least)
		{
			qs_add(w, "function", name,
				   "a position that is not a constant (the start at least 1, the length at least 0): PostgreSQL counts differently outside that");
			return;
		}
	}
}

/*
 * date_trunc(text, timestamptz) reads the session TimeZone, so it is admitted
 * only for a unit proven for every zone in the table, and only while the
 * session's zone is one of them. The unit must be a string constant
 * in the proven set, compared case-insensitively: anything else (a column, a
 * parameter, a unit PostgreSQL spells differently) stays on the heap.
 * Returns 0 if not proven, 1 for a unit proven in every admitted zone, 2 for
 * hour, which is proven only in the zones whose entry says so.
 */
static int
qs_unit_proven(const char *unit)
{
	static const char *const proven[] = {"microseconds", "milliseconds", "second", "minute", "day",
		"week", "month", "quarter", "year", "decade"};
	char		low[16];
	size_t		i;

	if (strlen(unit) >= sizeof(low))
		return 0;
	for (i = 0; i <= strlen(unit); i++)
	{
		char		c = unit[i];

		low[i] = (c >= 'A' && c <= 'Z') ? c + ('a' - 'A') : c;
	}
	for (i = 0; i < lengthof(proven); i++)
		if (strcmp(low, proven[i]) == 0)
			return 1;
	return strcmp(low, "hour") == 0 ? 2 : 0;
}

/* Is the session's TimeZone one the table admits (for hour, too, when asked)? */
static bool
qs_zone_ok(bool hour, char *why, size_t whylen)
{
	const char *zone = GetConfigOption("TimeZone", true, false);

	if (zone == NULL || strlen(zone) > 40 || !qs_name_allowed("timezone", zone))
	{
		snprintf(why, whylen, "time zone \"%s\" is not in the proven table", zone ? zone : "?");
		return false;
	}
	if (hour && !qs_name_allowed("timezone_hour", zone))
	{
		snprintf(why, whylen, "hour is not proven in time zone \"%s\"", zone);
		return false;
	}
	return true;
}

static void
qs_check_zone(QsWalk *w, FuncExpr *f, const char *name)
{
	Node	   *arg = f->args ? (Node *) linitial(f->args) : NULL;
	char	   *unit = NULL;
	int			kind = 0;
	char		why[QS_DETAIL_LEN];

	if (arg && IsA(arg, Const) && !((Const *) arg)->constisnull &&
		((Const *) arg)->consttype == TEXTOID)
		unit = text_to_cstring(DatumGetTextPP(((Const *) arg)->constvalue));
	if (unit)
		kind = qs_unit_proven(unit);
	if (kind == 0)
	{
		qs_add(w, "function", name, "the unit must be a string constant in the proven set");
		return;
	}
	w->zone_used = true;
	if (kind == 2)
		w->zone_hour = true;
	if (!qs_zone_ok(kind == 2, why, sizeof(why)))
		qs_add(w, "time zone", GetConfigOption("TimeZone", true, false), why);
}

/*
 * timestamptz(date) (the implicit cast under date_trunc('month', a date), or a comparison of a date
 * with a timestamptz) takes its time zone from the session: PostgreSQL makes local midnight of the
 * date, DuckDB does the same in its own TimeZone. Admitted only in a zone the "timezone_date" table
 * names (validate/tz_date.py), and the zone is checked again when the plan runs (QS_ZONE_CAST).
 */
static void
qs_check_zone_cast(QsWalk *w, const char *kind, const char *name)
{
	const char *zone = GetConfigOption("TimeZone", true, false);

	w->zone_cast = true;
	if (zone == NULL || strlen(zone) > 40 || !qs_name_allowed("timezone_date", zone))
		qs_add(w, kind, name,
			   psprintf("time zone \"%s\" is not proven for dates", zone ? zone : "?"));
}

/*
 * May a routed statement with these flags run in this session? The session's
 * zone must be admitted (qs_zone_ok), and DuckDB's TimeZone must be that zone:
 * pg_duckdb sets it whenever the session's changes (its GUC hook), and the
 * statement reads it back, failing (so: heap) if it is not. Nothing is set
 * here and nothing is restored: the statement leaves no zone behind.
 */
static bool
qs_zone_check(int flags, char *why, size_t whylen)
{
	const char *zone;
	char		sql[320];

	if ((flags & QS_ZONE_USED) && !qs_zone_ok((flags & QS_ZONE_HOUR) != 0, why, whylen))
		return false;
	if (flags & QS_ZONE_CAST)
	{
		zone = GetConfigOption("TimeZone", true, false);
		if (zone == NULL || strlen(zone) > 40 || !qs_name_allowed("timezone_date", zone))
		{
			snprintf(why, whylen, "time zone \"%s\" is not proven for dates (timestamptz(date))", zone ? zone : "?");
			return false;
		}
	}
	zone = GetConfigOption("TimeZone", true, false);
	snprintf(sql, sizeof(sql),
			 "SELECT CASE WHEN current_setting('TimeZone') = '%s' THEN 1 "
			 "ELSE error('DuckDB TimeZone is not the session TimeZone') END", zone);
	if (!qs_duck_raw(sql))
	{
		snprintf(why, whylen, "DuckDB's TimeZone is not the session's: %s", qs_duck_error);
		(void) qs_duck_end(true);
		return false;
	}
	return true;
}

/*
 * width_bucket(operand, bound1, bound2, count) on double precision. DuckDB has no such function, so the
 * router writes it out (qs_bucket_case) as the expression PostgreSQL computes, and admits it only where that
 * expression is exact and PostgreSQL raises no error: the operand is an integer converted to double
 * precision (never NaN or infinite, and exact), the bounds are integral constants below 2^31 in
 * magnitude and differ, and the count is an integer constant from 1 to 2^20. Then every product and
 * difference is an integer below 2^53, and the one division is correctly rounded in both engines, so the
 * floor of the quotient is the same. Anything else stays on the heap.
 */
static bool
qs_bucket_bound(Node *n, double *out)
{
	Const	   *c;
	double		v;

	/* a literal integer is converted to double precision at parse time: float8(integer) of a constant */
	if (IsA(n, FuncExpr) && ((FuncExpr *) n)->funcformat == COERCE_IMPLICIT_CAST &&
		((FuncExpr *) n)->funcresulttype == FLOAT8OID && list_length(((FuncExpr *) n)->args) == 1 &&
		IsA(linitial(((FuncExpr *) n)->args), Const))
	{
		Const	   *ic = (Const *) linitial(((FuncExpr *) n)->args);

		if (ic->constisnull || (ic->consttype != INT4OID && ic->consttype != INT2OID))
			return false;
		v = ic->consttype == INT4OID ? (double) DatumGetInt32(ic->constvalue) :
			(double) DatumGetInt16(ic->constvalue);
	}
	else
	{
		if (!IsA(n, Const))
			return false;
		c = (Const *) n;
		if (c->constisnull || c->consttype != FLOAT8OID)
			return false;
		v = DatumGetFloat8(c->constvalue);
	}
	if (v != floor(v) || fabs(v) >= 2147483648.0)	/* also false for NaN and infinities */
		return false;
	*out = v;
	return true;
}

static bool
qs_bucket_count(Node *n, int32 *out)
{
	Const	   *c;

	if (!IsA(n, Const))
		return false;
	c = (Const *) n;
	if (c->constisnull || c->consttype != INT4OID)
		return false;
	*out = DatumGetInt32(c->constvalue);
	return *out >= 1 && *out <= 1048576;
}

static bool
qs_bucket_operand_ok(Node *op)
{
	FuncExpr   *f;

	if (!IsA(op, FuncExpr))
		return false;
	f = (FuncExpr *) op;
	return f->funcformat == COERCE_IMPLICIT_CAST && f->funcresulttype == FLOAT8OID &&
		list_length(f->args) == 1 &&
		(exprType(linitial(f->args)) == INT2OID || exprType(linitial(f->args)) == INT4OID);
}

static void
qs_check_bucket(QsWalk *w, FuncExpr *f, const char *name)
{
	double		x1 = 0;
	double		x2 = 0;
	int32		k = 0;
	const char *why = NULL;

	if (list_length(f->args) != 4)
		why = "width_bucket takes four arguments";
	else if (!qs_bucket_operand_ok(linitial(f->args)) && !qs_bucket_bound(linitial(f->args), &x1))
		why = "the operand must be an integer converted to double precision, or an integral constant";
	else if (!qs_bucket_bound(lsecond(f->args), &x1) || !qs_bucket_bound(lthird(f->args), &x2))
		why = "the bounds must be integral constants of magnitude below 2^31";
	else if (x1 == x2)
		why = "the bounds must differ: PostgreSQL raises an error when they are equal";
	else if (!qs_bucket_count(lfourth(f->args), &k))
		why = "the count must be an integer constant from 1 to 2^20";
	if (why != NULL)
		qs_add(w, "function", name, why);
}

static Const *
qs_int4_const(int32 v)
{
	return makeConst(INT4OID, -1, InvalidOid, sizeof(int32), Int32GetDatum(v), false, true);
}

static Node *
qs_op2(const char *op, Node *l, Node *r)
{
	return (Node *) make_op(NULL, list_make1(makeString(pstrdup(op))), l, r, NULL, -1);
}

/* the expression PostgreSQL's width_bucket computes, for a call qs_check_bucket admitted */
static Node *
qs_bucket_case(FuncExpr *f)
{
	Node	   *op = linitial(f->args);
	Node	   *b1;
	Node	   *b2;
	Const	   *cnt = (Const *) lfourth(f->args);
	double		x1 = 0;
	double		x2 = 0;
	bool		up;
	int32		k = DatumGetInt32(cnt->constvalue);

	Node	   *dk;
	Node	   *lo;
	Node	   *hi;
	Node	   *quot;
	Node	   *fl;
	Node	   *idx;
	CaseExpr   *ce = makeNode(CaseExpr);
	CaseWhen   *w1 = makeNode(CaseWhen);
	CaseWhen   *w2 = makeNode(CaseWhen);
	Oid			floorargs[1] = {FLOAT8OID};
	Oid			floorfn;
	Oid			int4fn;

	/* qs_check_bucket admitted these: integral values, unequal; the constants are rebuilt as float8 */
	(void) qs_bucket_bound(lsecond(f->args), &x1);
	(void) qs_bucket_bound(lthird(f->args), &x2);
	up = x1 < x2;
	b1 = (Node *) makeConst(FLOAT8OID, -1, InvalidOid, sizeof(float8), Float8GetDatum(x1), false, FLOAT8PASSBYVAL);
	b2 = (Node *) makeConst(FLOAT8OID, -1, InvalidOid, sizeof(float8), Float8GetDatum(x2), false, FLOAT8PASSBYVAL);
	dk = (Node *) makeConst(FLOAT8OID, -1, InvalidOid, sizeof(float8), Float8GetDatum((float8) k), false,
							FLOAT8PASSBYVAL);
	/*
	 * PostgreSQL: dcount * (operand - bound1) / (bound2 - bound1) for bound1 < bound2, and
	 * dcount * (bound1 - operand) / (bound1 - bound2) when reversed; floor, then the bucket.
	 */
	if (up)
	{
		lo = qs_op2("<", copyObject(op), (Node *) copyObject(b1));
		hi = qs_op2(">=", copyObject(op), (Node *) copyObject(b2));
		quot = qs_op2("/",
					  qs_op2("*", copyObject(dk), qs_op2("-", copyObject(op), (Node *) copyObject(b1))),
					  qs_op2("-", (Node *) copyObject(b2), (Node *) copyObject(b1)));
	}
	else
	{
		lo = qs_op2(">", copyObject(op), (Node *) copyObject(b1));
		hi = qs_op2("<=", copyObject(op), (Node *) copyObject(b2));
		quot = qs_op2("/",
					  qs_op2("*", copyObject(dk), qs_op2("-", (Node *) copyObject(b1), copyObject(op))),
					  qs_op2("-", (Node *) copyObject(b1), (Node *) copyObject(b2)));
	}
	floorfn = LookupFuncName(list_make2(makeString("pg_catalog"), makeString("floor")), 1, floorargs, false);
	fl = (Node *) makeFuncExpr(floorfn, FLOAT8OID, list_make1(quot), InvalidOid, InvalidOid,
							   COERCE_EXPLICIT_CALL);
	int4fn = LookupFuncName(list_make2(makeString("pg_catalog"), makeString("int4")), 1, floorargs, false);
	fl = (Node *) makeFuncExpr(int4fn, INT4OID, list_make1(fl), InvalidOid, InvalidOid, COERCE_EXPLICIT_CAST);
	idx = qs_op2("+", fl, (Node *) qs_int4_const(1));

	w1->expr = (Expr *) lo;
	w1->result = (Expr *) qs_int4_const(0);
	w1->location = -1;
	w2->expr = (Expr *) hi;
	w2->result = (Expr *) qs_int4_const(k + 1);
	w2->location = -1;
	ce->casetype = INT4OID;
	ce->casecollid = InvalidOid;
	ce->arg = NULL;
	ce->args = list_make2(w1, w2);
	ce->defresult = (Expr *) idx;
	ce->location = -1;
	return (Node *) ce;
}

/* replaces each width_bucket that qs_check_bucket admitted; the rest of the tree is copied as it is */
static Node *
qs_bucket_mutator(Node *node, void *context)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) node;
		QsAllowEntry *e = qs_allow_lookup(QA_FUNC, f->funcid, InvalidOid);

		if (e && e->bucket)
			return qs_bucket_case(f);
	}
	if (IsA(node, Query))
		return (Node *) query_tree_mutator((Query *) node, qs_bucket_mutator, context, 0);
	return expression_tree_mutator(node, qs_bucket_mutator, context);
}

/*
 * ORDER BY / GROUP BY / DISTINCT / PARTITION BY items */
static void
qs_check_sortgroup(QsWalk *w, List *clauses, List *tlist, bool ordering, bool equality)
{
	ListCell   *lc;

	foreach(lc, clauses)
	{
		SortGroupClause *sgc = (SortGroupClause *) lfirst(lc);
		TargetEntry *tle;
		Oid			coll;

		if (!IsA(sgc, SortGroupClause))
		{
			qs_add(w, "feature", "grouping_sets", NULL);
			continue;
		}
		tle = get_sortgroupclause_tle(sgc, tlist);
		coll = exprCollation((Node *) tle->expr);
		if (ordering)
		{
			if (OidIsValid(sgc->sortop))
				qs_check_oper(w, sgc->sortop, coll);
			else
				qs_add(w, "feature", "unsortable_order", NULL);
		}
		if (equality)
		{
			if (OidIsValid(sgc->eqop))
				qs_check_oper(w, sgc->eqop, coll);
			else
				qs_add(w, "feature", "unhashable_group", NULL);
		}
	}
}

/*
 * A character constant is compared trimmed, as the engine's column values are (qs_build_mirror_body).
 * One with trailing blanks would keep them in the engine, where they are significant: refused.
 */
static void
qs_check_char_const(QsWalk *w, Const *c)
{
	char	   *txt;

	if (c->consttype != BPCHAROID || c->constisnull)
		return;
	txt = TextDatumGetCString(c->constvalue);
	if (txt[0] != '\0' && txt[strlen(txt) - 1] == ' ')
		qs_add(w, "constant", "character constant with trailing blanks",
			   "the engine would keep the blanks: write the constant without them");
}

/*
 * PostgreSQL's numeric carries its scale in each value; the mirror's decimal
 * carries it in the column. A literal PostgreSQL prints without a decimal
 * point, or has to quote, reaches DuckDB as DECIMAL(18,3) and drags every
 * result it touches to three decimals.
 */
static void
qs_check_const(QsWalk *w, Const *c)
{
	QsAllowEntry *e = qs_allow_lookup(QA_TYPE, c->consttype, InvalidOid);
	char	   *txt;
	bool		ok;

	qs_check_char_const(w, c);
	if (e == NULL || !e->need_typmod)
		return;
	if (c->constisnull)
	{
		qs_add(w, "constant", "NULL of a scaled type", "the mirror would give it a scale of its own");
		return;
	}
	if (c->consttype != NUMERICOID)
		return;
	txt = DatumGetCString(DirectFunctionCall1(numeric_out, c->constvalue));
	ok = isdigit((unsigned char) txt[0]) && strchr(txt, '.') != NULL &&
		strspn(txt, "0123456789.") == strlen(txt);
	if (!ok)
		qs_add(w, "constant", "numeric literal without a decimal point",
			   "the mirror would give it three decimals; write 2.0, or compare with it");
}

/*
 * Exact numeric arithmetic (docs/40, "Exact numeric"). PostgreSQL's numeric
 * adds, subtracts and multiplies exactly, and each result carries a scale of
 * its own: + and - keep the larger of the two scales, * adds them. DuckDB's
 * DECIMAL does the same when its declared width holds the result and gives
 * the result the scale the operands have, but it chooses the width itself:
 * the product of two DECIMAL(p<=18) is DECIMAL(18,..), so a product of more
 * than 18 digits overflows and DuckDB raises an error, which the router
 * answers from the heap (a slower answer, never a different one). Two rules
 * make the routed arithmetic exact where it can be:
 *
 *   - An integer operand (numeric(integer) of PostgreSQL) reaches DuckDB as a
 *     bare integer, which it gives three decimals when it makes it a decimal:
 *     n * 2 came back -9841.62000. Every such operand is cast to DECIMAL(p,0),
 *     p being the integer's digits, so the scale is the PostgreSQL one.
 *   - A product whose exact result can have more than 18 digits has both
 *     operands cast to DECIMAL(38,s), their own scale, so DuckDB computes it
 *     in 128 bits. Measured in DuckDB over 1M rows, that costs about 10% more
 *     for the product (sum(a*2.0) 8.9 ms, the same sum in 128 bits 9.9 ms); a
 *     product that fits 18 digits is not cast.
 *
 * The digit bound is computed from the declared types (a column's precision, a
 * literal's digits, an integer's width); a value of a numeric(p,s) column has
 * at most p digits, so the bound is exact for what the mirror holds. The
 * statement is refused when a result can have more than 38 digits, and when a
 * sum() argument has more than 26 (qs_expr_walker): DuckDB would raise an
 * error for such a value, and an error raised after rows have streamed to the
 * client would be one the heap does not give. Within the bound the cast
 * decides only whether a product needs the 128-bit width (qs_widen_mutator).
 */
#define QS_NUM_NARROW_DIGITS	18
#define QS_NUM_WIDE_DIGITS		38
#define QS_NUM_MAX_BOUND		1000

static bool
qs_num_arith(Oid funcid)
{
	return funcid == F_NUMERIC_ADD || funcid == F_NUMERIC_SUB || funcid == F_NUMERIC_MUL;
}

/* the digits an integer of this width has, when numeric(integer) widens it; 0 for any other function */
static int
qs_num_int_digits(Oid funcid)
{
	switch (funcid)
	{
		case F_NUMERIC_INT2:	/* numeric(smallint): pg_proc 1782 */
			return 5;
		case F_NUMERIC_INT4:	/* numeric(integer): pg_proc 1740 */
			return 10;
		case F_NUMERIC_INT8:	/* numeric(bigint): pg_proc 1781 */
			return 19;
		default:
			return 0;
	}
}

/* an integer operand: numeric(integer) as an implicit cast, its digits; 0 otherwise */
static int
qs_num_int_operand(Node *node)
{
	FuncExpr   *f;

	if (node == NULL || !IsA(node, FuncExpr))
		return 0;
	f = (FuncExpr *) node;
	if (f->funcformat != COERCE_IMPLICIT_CAST)
		return 0;
	return qs_num_int_digits(f->funcid);
}

/*
 * The digits an expression of type numeric can have, from the declared types:
 * intd before the point and scale after it. False where it is not known.
 */
static bool
qs_num_bound(Node *node, int *intd, int *scale)
{
	int			digits;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;
		int32		tm;

		if (v->vartype != NUMERICOID || v->vartypmod < VARHDRSZ)
			return false;
		tm = v->vartypmod - VARHDRSZ;
		*scale = tm & 0xffff;
		*intd = (tm >> 16) - *scale;
		return *intd >= 0;
	}
	if (IsA(node, Const))
	{
		Const	   *c = (Const *) node;
		char	   *txt;
		int			ints = 0,
					fracs = 0;
		bool		point = false;
		const char *p;

		if (c->consttype != NUMERICOID || c->constisnull)
			return false;
		txt = DatumGetCString(DirectFunctionCall1(numeric_out, c->constvalue));
		for (p = txt; *p; p++)
		{
			if (*p == '-')
				continue;
			if (*p == '.')
			{
				point = true;
				continue;
			}
			if (!isdigit((unsigned char) *p))
				return false;		/* NaN, Infinity */
			if (point)
				fracs++;
			else
				ints++;
		}
		*intd = ints;
		*scale = fracs;
		return true;
	}
	if ((digits = qs_num_int_operand(node)) > 0)
	{
		Node	   *arg = (Node *) linitial(((FuncExpr *) node)->args);

		*intd = digits;
		*scale = 0;
		/* an integer literal has the digits of its value (the wrap still gives the type's precision) */
		if (IsA(arg, Const) && !((Const *) arg)->constisnull)
		{
			Const	   *c = (Const *) arg;
			uint64		m;
			int			n = 1;

			if (c->consttype == INT8OID)
			{
				int64		v = DatumGetInt64(c->constvalue);

				m = v < 0 ? (uint64) (-(v + 1)) + 1 : (uint64) v;
			}
			else
			{
				int64		v = c->consttype == INT4OID ? (int64) DatumGetInt32(c->constvalue) :
					(int64) DatumGetInt16(c->constvalue);

				m = v < 0 ? (uint64) (-v) : (uint64) v;
			}
			for (; m >= 10; m /= 10)
				n++;
			*intd = n;
		}
		return true;
	}
	if (IsA(node, OpExpr) && qs_num_arith(((OpExpr *) node)->opfuncid) &&
		list_length(((OpExpr *) node)->args) == 2)
	{
		OpExpr	   *op = (OpExpr *) node;
		int			ai,
					as,
					bi,
					bs;

		if (!qs_num_bound(linitial(op->args), &ai, &as) ||
			!qs_num_bound(lsecond(op->args), &bi, &bs))
			return false;
		if (op->opfuncid == F_NUMERIC_MUL)
		{
			*intd = ai + bi;
			*scale = as + bs;
		}
		else
		{
			*intd = Max(ai, bi) + 1;
			*scale = Max(as, bs);
		}
		return *intd <= QS_NUM_MAX_BOUND && *scale <= QS_NUM_MAX_BOUND;
	}
	return false;
}

/* numeric(p,s) of its argument, as a cast DuckDB gives DECIMAL(p,s) */
static Node *
qs_num_wrap(Node *arg, int prec, int scale)
{
	int32		typmod = VARHDRSZ + (prec << 16) + scale;
	List	   *args;

	args = list_make3(arg,
					  makeConst(INT4OID, -1, InvalidOid, sizeof(int32), Int32GetDatum(typmod), false, true),
					  makeBoolConst(false, false));
	return (Node *) makeFuncExpr(F_NUMERIC_NUMERIC_INT4, NUMERICOID, args, InvalidOid, InvalidOid,
								 COERCE_EXPLICIT_CAST);
}

/*
 * The routed statement's arithmetic, rewritten for DuckDB (qs_check_arith
 * decided it may be routed). Each operand of + - * is cast as the rules above
 * say. The cast changes no value: a DECIMAL(38,s) holds every DECIMAL(p,s).
 */
static Node *
qs_widen_mutator(Node *node, void *context)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Query))
		return (Node *) query_tree_mutator((Query *) node, qs_widen_mutator, context, 0);
	if (IsA(node, OpExpr) && qs_num_arith(((OpExpr *) node)->opfuncid) &&
		list_length(((OpExpr *) node)->args) == 2)
	{
		OpExpr	   *orig = (OpExpr *) node;
		OpExpr	   *op;
		List	   *args = NIL;
		ListCell   *la,
				   *lo;
		int			intd = 0,
					scale = 0;
		bool		wide;

		/* the bound is taken from the original tree: the operands are about to change */
		wide = qs_num_bound(node, &intd, &scale) && intd + scale > QS_NUM_NARROW_DIGITS;
		op = (OpExpr *) expression_tree_mutator(node, qs_widen_mutator, context);
		forboth(la, op->args, lo, orig->args)
		{
			Node	   *arg = (Node *) lfirst(la);
			Node	   *src = (Node *) lfirst(lo);
			int			digits = qs_num_int_operand(src);
			int			s = 0;

			if (digits > 0)
				arg = qs_num_wrap(arg, wide ? QS_NUM_WIDE_DIGITS : digits, 0);
			else if (wide && qs_num_bound(src, &intd, &s))
				arg = qs_num_wrap(arg, QS_NUM_WIDE_DIGITS, s);
			args = lappend(args, arg);
		}
		op->args = args;
		return (Node *) op;
	}
	return expression_tree_mutator(node, qs_widen_mutator, context);
}

/*
 * Where an overflow may be raised (docs/40, "Exact numeric"). DuckDB never returns a wrong
 * DECIMAL value: when an operation's result does not fit DECIMAL(38), or a sum's running total
 * does not, it raises an error (checked for +, *, sum, avg and the 128-bit paths in DuckDB 2.0.1).
 * PostgreSQL's numeric has no such limit, so the heap answers the statement, and the router answers
 * it from the heap on a mirror error before any row has been sent (qs_mirror_error_ok). After a
 * row has been sent the client would see the error, so a risky operation is routed only where no
 * row can have been sent yet:
 *
 *   - its input: WHERE, join quals, group keys and aggregate arguments of a query that aggregates
 *     or sorts, which consume all their input before the first output row;
 *   - its output: the target list and HAVING of a query whose output is a sort's output (the sort
 *     consumes the rows first), or of an aggregate without GROUP BY (one output row, produced after
 *     all input).
 *
 * Anywhere else (a streaming projection, a filter of a plain scan, a subquery, whose rows might have
 * been sent) the statement is refused. This is the integer rule's counterpart: integer overflow is an
 * error PostgreSQL raises, which the mirror may skip (tolerate_lost_errors); numeric overflow is an
 * error only the mirror raises, which the heap answers, so it needs position, not a setting.
 */
typedef struct QsRisk
{
	QsWalk	   *w;
	bool		safe;			/* the expression being walked is in a position where no row was sent */
	bool		top;			/* this level is the statement's own query (not a subquery) */
} QsRisk;

static bool
qs_risk_walker(Node *node, void *context)
{
	QsRisk	   *r = (QsRisk *) context;

	if (node == NULL)
		return false;
	check_stack_depth();
	if (IsA(node, Query))
	{
		QsRisk		inner = {r->w, false, false};

		query_tree_walker((Query *) node, qs_risk_walker, &inner, 0);
		return false;
	}
	if (IsA(node, Aggref))
	{
		Aggref	   *a = (Aggref *) node;
		bool		saved = r->safe;
		bool		here = r->top && a->agglevelsup == 0;

		/* an aggregate consumes its arguments; it is the statement's own only at this level */
		if (a->aggfnoid == F_SUM_NUMERIC && !here)
			qs_add(r->w, "aggregate", "sum(numeric) below a subquery", "its rows may have been sent");
		r->safe = here;
		expression_tree_walker(node, qs_risk_walker, context);
		r->safe = saved;
		return false;
	}
	if (IsA(node, OpExpr) && qs_num_arith(((OpExpr *) node)->opfuncid) && !r->safe)
		qs_add(r->w, "feature", "numeric arithmetic in a streaming position",
			   "an overflow would be raised after rows were sent; see docs/40 (Exact numeric)");
	return expression_tree_walker(node, qs_risk_walker, context);
}

/*
 * The statement's own query: its target list and HAVING are output positions, its WHERE and join
 * quals are input positions, its subqueries are not safe at all (qs_risk_walker).
 */
static void
qs_numeric_positions(Query *q, QsWalk *w)
{
	QsRisk		r;
	bool		input_safe = q->hasAggs || q->sortClause != NIL;
	bool		output_safe = q->sortClause != NIL || (q->hasAggs && q->groupClause == NIL);
	ListCell   *lc;

	r.w = w;
	r.top = true;
	r.safe = output_safe;
	foreach(lc, q->targetList)
		qs_risk_walker((Node *) lfirst_node(TargetEntry, lc)->expr, &r);
	r.safe = output_safe;
	qs_risk_walker(q->havingQual, &r);
	/* the join tree: WHERE and each join's quals; the RTEs' subqueries are walked as nested queries */
	r.safe = input_safe;
	qs_risk_walker((Node *) q->jointree, &r);
	foreach(lc, q->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY)
			qs_risk_walker((Node *) rte->subquery, &r);
	}
	foreach(lc, q->cteList)
		qs_risk_walker(((CommonTableExpr *) lfirst(lc))->ctequery, &r);
}

/* CASE, COALESCE, GREATEST/LEAST: values of several scales in one column */
static void
qs_check_merge(QsWalk *w, Oid typid, int32 typmod, const char *what)
{
	QsAllowEntry *e = qs_allow_lookup(QA_TYPE, typid, InvalidOid);

	if (e && e->need_typmod && typmod < 0)
		qs_add(w, "feature", psprintf("%s merging %s of different scales", what, qs_type_name(typid)),
			   "PostgreSQL keeps each value's scale, the mirror one per column");
}

static const char *
qs_node_name(NodeTag tag)
{
	switch (tag)
	{
		case T_BoolExpr:
			return "BoolExpr";
		case T_NullTest:
			return "NullTest";
		case T_BooleanTest:
			return "BooleanTest";
		case T_CaseExpr:
			return "CaseExpr";
		case T_CoalesceExpr:
			return "CoalesceExpr";
		case T_MinMaxExpr:
			return "MinMaxExpr";
		case T_NullIfExpr:
			return "NullIfExpr";
		case T_DistinctExpr:
			return "DistinctExpr";
		case T_CollateExpr:
			return "CollateExpr";
		case T_ArrayExpr:
			return "ArrayExpr";
		case T_RowExpr:
			return "RowExpr";
		case T_RowCompareExpr:
			return "RowCompareExpr";
		case T_SQLValueFunction:
			return "SQLValueFunction";
		case T_CoerceToDomain:
			return "CoerceToDomain";
		case T_ArrayCoerceExpr:
			return "ArrayCoerceExpr";
		case T_ConvertRowtypeExpr:
			return "ConvertRowtypeExpr";
		case T_FieldSelect:
			return "FieldSelect";
		case T_SubscriptingRef:
			return "SubscriptingRef";
		case T_GroupingFunc:
			return "GroupingFunc";
		case T_NamedArgExpr:
			return "NamedArgExpr";
		case T_XmlExpr:
			return "XmlExpr";
		case T_JsonValueExpr:
			return "JsonValueExpr";
		case T_JsonConstructorExpr:
			return "JsonConstructorExpr";
		case T_JsonIsPredicate:
			return "JsonIsPredicate";
		case T_JsonExpr:
			return "JsonExpr";
		case T_NextValueExpr:
			return "NextValueExpr";
		case T_CurrentOfExpr:
			return "CurrentOfExpr";
		case T_SetToDefault:
			return "SetToDefault";
		case T_TableFunc:
			return "TableFunc";
		case T_TableSampleClause:
			return "TableSampleClause";
		default:
			return NULL;
	}
}

static bool
qs_expr_walker(Node *node, void *context)
{
	QsWalk	   *w = (QsWalk *) context;

	if (node == NULL)
		return false;
	check_stack_depth();

	switch (nodeTag(node))
	{
		case T_Query:
			qs_walk_query((Query *) node, w);
			return false;

			/* containers with no semantics of their own */
		case T_List:
		case T_TargetEntry:
		case T_FromExpr:
		case T_RangeTblRef:
		case T_CommonTableExpr:
		case T_CaseWhen:
		case T_WindowClause:
		case T_RangeTblFunction:
		case T_SortGroupClause:
			break;

		case T_Var:
			{
				Var		   *v = (Var *) node;

				qs_check_type(w, v->vartype, "column");
				break;
			}
		case T_Const:
			qs_check_type(w, ((Const *) node)->consttype, "constant");
			qs_check_const(w, (Const *) node);
			break;
		case T_CaseTestExpr:
			qs_check_type(w, ((CaseTestExpr *) node)->typeId, "CASE operand");
			break;
		case T_Param:
			{
				Param	   *p = (Param *) node;

				qs_check_type(w, p->paramtype, "parameter");
				/* a bound character value may carry trailing blanks the engine would keep */
				if (p->paramtype == BPCHAROID)
					qs_add(w, "parameter", "character parameter", "its value may have trailing blanks");
				if (p->paramkind == PARAM_EXTERN)
				{
					w->has_extern_param = true;
					w->params = bms_add_member(w->params, p->paramid);
				}
				else if (p->paramkind != PARAM_SUBLINK)
					qs_add(w, "node", "Param(exec)", NULL);
				break;
			}
		case T_OpExpr:
			{
				OpExpr	   *op = (OpExpr *) node;
				QsAllowEntry *e = qs_allow_lookup(QA_OPER, op->opno, InvalidOid);

				qs_check_oper(w, op->opno, op->inputcollid);
				if (op->opretset)
					qs_add(w, "feature", "srf", NULL);
				if (e && e->zone_cast)
					qs_check_zone_cast(w, "operator", format_operator_extended(op->opno, FORMAT_OPERATOR_FORCE_QUALIFY));
				if (e && e->cmp)
				{
					ListCell   *la;

					/*
					 * A comparison does not care what scale its operands were
					 * given, so a bare literal and an implicit widening cast
					 * are exact here and nowhere else.
					 */
					foreach(la, op->args)
					{
						Node	   *arg = (Node *) lfirst(la);

						if (IsA(arg, Const))
						{
							qs_check_type(w, ((Const *) arg)->consttype, "constant");
							qs_check_char_const(w, (Const *) arg);
						}
						else if (IsA(arg, FuncExpr) && ((FuncExpr *) arg)->funcformat == COERCE_IMPLICIT_CAST &&
								 (e = qs_allow_lookup(QA_FUNC, ((FuncExpr *) arg)->funcid, InvalidOid)) != NULL &&
								 e->cmp_only)
							qs_expr_walker((Node *) ((FuncExpr *) arg)->args, w);
						else
							qs_expr_walker(arg, w);
					}
					return false;
				}
				if (qs_num_arith(op->opfuncid) && list_length(op->args) == 2)
				{
					ListCell   *la;

					/*
					 * The scale of each result is the PostgreSQL one (qs_widen_mutator casts the operands so).
					 * Whether the value fits DuckDB's DECIMAL(38) is not decided here: DuckDB raises an error
					 * when it does not (qs_numeric_positions says where such an error is allowed). An integer
					 * operand is exact here: the router casts it to its own DECIMAL(p,0).
					 */
					foreach(la, op->args)
					{
						Node	   *arg = (Node *) lfirst(la);

						if (qs_num_int_operand(arg) > 0)
						{
							FuncExpr   *f = (FuncExpr *) arg;

							qs_check_func(w, QA_FUNC, f->funcid, f->inputcollid);
							qs_expr_walker((Node *) f->args, w);
						}
						else
							qs_expr_walker(arg, w);
					}
					return false;
				}
				break;
			}
		case T_DistinctExpr:
		case T_NullIfExpr:
			{
				OpExpr	   *op = (OpExpr *) node;

				qs_need(w, "node", qs_node_name(nodeTag(node)));
				qs_check_oper(w, op->opno, op->inputcollid);
				break;
			}
		case T_ScalarArrayOpExpr:
			{
				ScalarArrayOpExpr *sa = (ScalarArrayOpExpr *) node;
				Node	   *arr = (Node *) lsecond(sa->args);

				qs_check_oper(w, sa->opno, sa->inputcollid);
				qs_need(w, "feature", sa->useOr ? "in_list" : "all_list");
				if (IsA(arr, ArrayExpr) && !((ArrayExpr *) arr)->multidims)
				{
					/* x IN (a, b, c): the elements matter, the array type does not */
					qs_expr_walker((Node *) linitial(sa->args), w);
					qs_expr_walker((Node *) ((ArrayExpr *) arr)->elements, w);
					return false;
				}
				qs_add(w, "feature", "scalar_array_op", "the array is not a plain list");
				break;
			}
		case T_FuncExpr:
			{
				FuncExpr   *f = (FuncExpr *) node;
				QsAllowEntry *e = qs_allow_lookup(QA_FUNC, f->funcid, InvalidOid);

				qs_check_func(w, QA_FUNC, f->funcid, f->inputcollid);
				if (e && e->zone)
					qs_check_zone(w, f, format_procedure_extended(f->funcid, FORMAT_PROC_FORCE_QUALIFY));
				if (e && e->bucket)
				{
					w->bucket_used = true;
					qs_check_bucket(w, f, format_procedure_extended(f->funcid, FORMAT_PROC_FORCE_QUALIFY));
				}
				if (e && e->zone_cast)
					qs_check_zone_cast(w, "function", format_procedure_extended(f->funcid, FORMAT_PROC_FORCE_QUALIFY));
				if (e && e->cmp_only)
					qs_add(w, "function", format_procedure_extended(f->funcid, FORMAT_PROC_FORCE_QUALIFY),
						   "exact only as the operand of a comparison");
				if (e && e->constpos)
					qs_check_positions(w, f, format_procedure_extended(f->funcid, FORMAT_PROC_FORCE_QUALIFY));
				if (f->funcretset)
					qs_add(w, "feature", "srf", NULL);
				if (f->funcvariadic)
					qs_add(w, "feature", "variadic", NULL);
				break;
			}
		case T_Aggref:
			{
				Aggref	   *a = (Aggref *) node;

				qs_check_func(w, QA_AGG, a->aggfnoid, a->inputcollid);
				/* array_agg(char(n)) holds padded elements: the engine's would be trimmed */
				if (get_element_type(a->aggtype) == BPCHAROID)
					qs_add(w, "aggregate", "array of character", "the elements would lose their padding");
				if (a->aggkind != AGGKIND_NORMAL)
					qs_add(w, "feature", "ordered_set_agg", NULL);
				if (a->aggvariadic)
					qs_add(w, "feature", "variadic", NULL);
				if (a->aggfilter)
					qs_need(w, "feature", "agg_filter");
				if (a->aggdistinct)
				{
					qs_need(w, "feature", "agg_distinct");
					qs_check_sortgroup(w, a->aggdistinct, a->args, false, true);
				}
				if (a->aggorder)
				{
					qs_need(w, "feature", "agg_order_by");
					qs_check_sortgroup(w, a->aggorder, a->args, true, false);
				}
				if (a->agglevelsup > 0)
					qs_need(w, "feature", "outer_aggregate");
				break;
			}
		case T_WindowFunc:
			{
				WindowFunc *wf = (WindowFunc *) node;

				qs_check_func(w, QA_WINDOW, wf->winfnoid, wf->inputcollid);
				if (wf->aggfilter)
					qs_need(w, "feature", "agg_filter");
				break;
			}
		case T_RelabelType:
			{
				RelabelType *r = (RelabelType *) node;
				Oid			src = exprType((Node *) r->arg);

				if (src != r->resulttype && !qs_allow_lookup(QA_CAST, src, r->resulttype))
					qs_add(w, "cast", psprintf("%s->%s", qs_type_name(src), qs_type_name(r->resulttype)), "binary coercion");
				break;
			}
		case T_CoerceViaIO:
			{
				CoerceViaIO *c = (CoerceViaIO *) node;
				Oid			src = exprType((Node *) c->arg);
				QsAllowEntry *e = qs_allow_lookup(QA_CAST, src, c->resulttype);

				if (!e || !e->io)
					qs_add(w, "cast", psprintf("%s->%s", qs_type_name(src), qs_type_name(c->resulttype)), "I/O conversion");
				break;
			}
		case T_SubLink:
			{
				SubLink    *s = (SubLink *) node;

				qs_need(w, "feature",
						s->subLinkType == EXISTS_SUBLINK ? "sublink_exists" :
						s->subLinkType == ANY_SUBLINK ? "sublink_any" :
						s->subLinkType == ALL_SUBLINK ? "sublink_all" :
						s->subLinkType == EXPR_SUBLINK ? "sublink_expr" : "sublink_other");
				break;
			}
		case T_JoinExpr:
			{
				JoinExpr   *j = (JoinExpr *) node;

				qs_need(w, "feature",
						j->jointype == JOIN_INNER ? "join_inner" :
						j->jointype == JOIN_LEFT ? "join_left" :
						j->jointype == JOIN_RIGHT ? "join_right" :
						j->jointype == JOIN_FULL ? "join_full" : "join_other");
				break;
			}
		case T_SetOperationStmt:
			{
				SetOperationStmt *s = (SetOperationStmt *) node;
				ListCell   *lg,
						   *lcoll;

				qs_need(w, "feature",
						s->op == SETOP_UNION ? (s->all ? "union_all" : "union") :
						s->op == SETOP_INTERSECT ? (s->all ? "intersect_all" : "intersect") :
						(s->all ? "except_all" : "except"));
				forboth(lg, s->groupClauses, lcoll, s->colCollations)
				{
					SortGroupClause *sgc = (SortGroupClause *) lfirst(lg);

					if (IsA(sgc, SortGroupClause) && OidIsValid(sgc->eqop))
						qs_check_oper(w, sgc->eqop, lfirst_oid(lcoll));
				}
				forboth(lg, s->colTypes, lcoll, s->colTypmods)
				{
					if (lfirst_oid(lg) == BPCHAROID)
						qs_add(w, "set operation column", "character", "the output of a set operation would lose the padding of char(n)");
					qs_check_type(w, lfirst_oid(lg), "set operation column");
					qs_check_merge(w, lfirst_oid(lg), lfirst_int(lcoll), "set operation");
				}
				break;
			}
		default:
			{
				const char *name = qs_node_name(nodeTag(node));

				if (IsA(node, CaseExpr) || IsA(node, CoalesceExpr) || IsA(node, MinMaxExpr))
					qs_check_merge(w, exprType(node), exprTypmod(node), name);
				if (name)
					qs_need(w, "node", name);
				else
					qs_add(w, "node", psprintf("tag%d", (int) nodeTag(node)), "node type this version does not know");
				break;
			}
	}
	return expression_tree_walker(node, qs_expr_walker, context);
}

static void
qs_walk_rte(Query *q, RangeTblEntry *rte, QsWalk *w)
{
	switch (rte->rtekind)
	{
		case RTE_RELATION:
			{
				QsMirror   *m = qs_mirror_lookup(rte->relid);
				char	   *relname;

				if (m == NULL || !m->usable)
				{
					relname = (m && m->heapname) ? m->heapname : get_rel_name(rte->relid);
					w->n_unmirrored++;
					qs_add(w, "relation", relname ? relname : "?",
						   m ? (m->reason ? m->reason : "unusable") : "not registered in quicksilver.mirrors");
					break;
				}
				w->mirrors = list_append_unique_ptr(w->mirrors, m);
				if (rte->relkind != RELKIND_RELATION)
					qs_add(w, "relation", m->heapname, "not a plain table");
				/* relhassubclass is only a hint that outlives the last child */
				if (rte->inh && has_subclass(rte->relid) &&
					find_inheritance_children(rte->relid, NoLock) != NIL)
					qs_add(w, "relation", m->heapname, "has inheritance children");
				if (m->rls || rte->securityQuals != NIL)
					qs_add(w, "relation", m->heapname, "row-level security is enabled");
				if (rte->tablesample)
					qs_add(w, "feature", "tablesample", NULL);
				if (rte->perminfoindex > 0)
				{
					RTEPermissionInfo *pi = getRTEPermissionInfo(q->rteperminfos, rte);
					int			col = -1;

					while ((col = bms_next_member(pi->selectedCols, col)) >= 0)
					{
						AttrNumber	attno = col + FirstLowInvalidHeapAttributeNumber;

						if (attno == InvalidAttrNumber)
							qs_need(w, "feature", "whole_row");
						else if (attno < 0)
							qs_add(w, "feature", "system_column", NULL);
						else if (attno > m->natts || !m->col_ok[attno - 1])
							qs_add(w, "column", psprintf("%s.%s", m->heapname, get_attname(rte->relid, attno, true)),
								   attno <= m->natts ? m->col_why[attno - 1] : "added after the registry was read");
						else
						{
							Oid			typid;
							int32		typmod;
							Oid			coll;
							QsAllowEntry *e;

							get_atttypetypmodcoll(rte->relid, attno, &typid, &typmod, &coll);
							e = qs_allow_lookup(QA_TYPE, typid, InvalidOid);
							if (e && e->need_typmod && typmod < 0)
								qs_add(w, "column", psprintf("%s.%s", m->heapname, get_attname(rte->relid, attno, true)),
									   "declared without precision: the mirror cannot hold it exactly");
						}
					}
				}
				else
					qs_add(w, "relation", m->heapname, "no permission entry");
				break;
			}
		case RTE_SUBQUERY:
			/*
			 * A security_barrier view promises that no predicate of the
			 * caller's is evaluated on a row the view hides. DuckDB makes no
			 * such promise about the statement it is given.
			 */
			if (rte->security_barrier)
				qs_add(w, "feature", "security_barrier", "a security_barrier view: the mirror may evaluate a predicate before the barrier");
			qs_need(w, "feature", "subquery_in_from");
			if (rte->lateral)
				qs_need(w, "feature", "lateral");
			break;
		case RTE_JOIN:
		case RTE_RESULT:
		case RTE_CTE:
			break;
		case RTE_VALUES:
			qs_need(w, "feature", "values");
			break;
		case RTE_FUNCTION:
			qs_add(w, "feature", "function_in_from", NULL);
			break;
		default:
			qs_add(w, "feature", "special_range_table_entry", NULL);
			break;
	}
}

static void
qs_walk_query(Query *q, QsWalk *w)
{
	ListCell   *lc;

	if (q->commandType != CMD_SELECT || q->utilityStmt != NULL)
		qs_add(w, "feature", "not_select", NULL);
	if (q->rowMarks != NIL)
		qs_add(w, "feature", "row_locking", "FOR UPDATE/SHARE");
	if (q->hasModifyingCTE)
		qs_add(w, "feature", "modifying_cte", NULL);
	if (q->cteList != NIL)
		qs_need(w, "feature", q->hasRecursive ? "recursive_cte" : "cte");
	if (q->groupClause != NIL || q->groupingSets != NIL)
	{
		qs_need(w, "feature", "group_by");
		if (q->groupingSets != NIL)
			qs_add(w, "feature", "grouping_sets", NULL);
		qs_check_sortgroup(w, q->groupClause, q->targetList, false, true);
	}
	if (q->havingQual != NULL)
		qs_need(w, "feature", "having");
	if (q->distinctClause != NIL)
	{
		qs_need(w, "feature", q->hasDistinctOn ? "distinct_on" : "distinct");
		qs_check_sortgroup(w, q->distinctClause, q->targetList, false, true);
	}
	if (q->sortClause != NIL)
	{
		qs_need(w, "feature", "order_by");
		qs_check_sortgroup(w, q->sortClause, q->targetList, true, false);
	}
	if (q->limitCount != NULL)
	{
		qs_need(w, "feature", "limit");
		if (q->limitOption == LIMIT_OPTION_WITH_TIES)
			qs_need(w, "feature", "with_ties");
	}
	if (q->limitOffset != NULL)
		qs_need(w, "feature", "offset");
	if ((q->limitCount != NULL || q->limitOffset != NULL) && q->sortClause == NIL)
		qs_need(w, "feature", "limit_without_order_by");
	if (q->hasTargetSRFs)
		qs_add(w, "feature", "srf", NULL);
	if (q->windowClause != NIL || q->hasWindowFuncs)
	{
		qs_need(w, "feature", "window");
		foreach(lc, q->windowClause)
		{
			WindowClause *wc = lfirst_node(WindowClause, lc);

			qs_check_sortgroup(w, wc->partitionClause, q->targetList, false, true);
			qs_check_sortgroup(w, wc->orderClause, q->targetList, true, true);
			if (wc->frameOptions != FRAMEOPTION_DEFAULTS)
				qs_need(w, "feature", "window_frame");
		}
	}
	foreach(lc, q->rtable)
		qs_walk_rte(q, lfirst_node(RangeTblEntry, lc), w);

	/*
	 * every expression, every sublink, every subquery and CTE below this level.
	 * Not the join alias lists: they name every column of a join, referenced or
	 * not, so a jsonb column that no expression reads would fail the walk. A
	 * column that is read still is: its Var is in the target list, the quals or
	 * the sort (docs/40, "Join aliases").
	 */
	query_tree_walker(q, qs_expr_walker, w, QTW_IGNORE_JOINALIASES);
}

/* The whole statement. Returns the walk; safe iff constructs == NIL. */
static void
qs_analyse(Query *q, QsWalk *w)
{
	ListCell   *lc;

	MemoryContext old = CurrentMemoryContext;

	memset(w, 0, sizeof(*w));

	/*
	 * The walk only reads the tree and the catalog caches. If it trips over
	 * something anyway, that is one more reason to stay on the heap, not a
	 * reason to fail the user's statement.
	 */
	PG_TRY();
	{
		qs_walk_query(q, w);
		qs_numeric_positions(q, w);
		foreach(lc, q->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			if (!tle->resjunk)
			{
				Oid			typid = exprType((Node *) tle->expr);

				qs_check_type(w, typid, "output column");
				/*
				 * A character value is returned padded to its length, which only a column of a
				 * declared char(n) carries: its trimmed engine value is padded back to that length on
				 * the way out. Any other character output (a CASE, a constant, an expression with no
				 * length) would come back trimmed where PostgreSQL pads it.
				 */
				if (typid == BPCHAROID &&
					!(IsA(tle->expr, Var) && exprTypmod((Node *) tle->expr) >= 0))
					qs_add(w, "output column", "character", "returned padded: only a char(n) column of the query is");
			}
		}
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		if (qs_must_rethrow(ed->sqlerrcode))
			PG_RE_THROW();
		FlushErrorState();
		qs_add(w, "node", "walk_error", ed->message);
	}
	PG_END_TRY();
}

/* ================================================================ decisions */

static void
qs_record(uint64 queryid, bool mirror, QsReason reason, const char *detail, List *constructs,
		  double cost, double rows)
{
	bool		at_execution = (cost == 0 && rows == 0 && !mirror && qs_in_begin);

	if (qs_nesting > 0 && !at_execution)
	{
		/* a statement inside a function: counted, but it is not "the last statement" */
		if (qs_shared)
			pg_atomic_fetch_add_u64(&qs_shared->reasons[reason], 1);
		return;
	}
	qs_last.valid = true;
	qs_last.fresh = true;
	qs_last.mirror = mirror;
	qs_last.reason = reason;
	qs_last.queryid = queryid;
	qs_last.cost = cost;
	qs_last.rows = rows;
	strlcpy(qs_last.detail, detail ? detail : "", sizeof(qs_last.detail));
	if (qs_last.constructs.data == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);

		initStringInfo(&qs_last.constructs);
		MemoryContextSwitchTo(old);
	}
	resetStringInfo(&qs_last.constructs);
	qs_constructs_json(&qs_last.constructs, constructs);

	if (qs_log_decisions)
		ereport(LOG,
				(errmsg("quicksilver: %s: %s%s%s constructs=%s", mirror ? "mirror" : "heap",
						qs_reason_names[reason], detail && detail[0] ? ": " : "", detail ? detail : "",
						qs_last.constructs.data),
				 errhidestmt(false)));

	if (qs_shared)
	{
		QsStatKey	key;
		QsStatEntry *e;
		bool		found = true;

		memset(&key, 0, sizeof(key));
		key.dbid = MyDatabaseId;
		key.queryid = queryid;
		pg_atomic_fetch_add_u64(&qs_shared->reasons[reason], 1);

		/* the common case touches an existing entry under a shared lock */
		LWLockAcquire(qs_shared->lock, LW_SHARED);
		e = hash_search(qs_stat_hash, &key, HASH_FIND, NULL);
		if (e == NULL)
		{
			LWLockRelease(qs_shared->lock);
			LWLockAcquire(qs_shared->lock, LW_EXCLUSIVE);
			e = hash_search(qs_stat_hash, &key,
							hash_get_num_entries(qs_stat_hash) < qs_stats_max ? HASH_ENTER : HASH_FIND, &found);
			if (e && !found)
			{
				pg_atomic_init_u64(&e->n_mirror, 0);
				pg_atomic_init_u64(&e->n_heap, 0);
				pg_atomic_init_u64(&e->n_fallback, 0);
			}
		}
		if (e)
		{
			if (reason == QR_FALLBACK)
				pg_atomic_fetch_add_u64(&e->n_fallback, 1);
			if (at_execution)
			{
				/* it was counted as routed when it was planned */
				if (pg_atomic_read_u64(&e->n_mirror) > 0)
					pg_atomic_fetch_sub_u64(&e->n_mirror, 1);
				pg_atomic_fetch_add_u64(&e->n_heap, 1);
			}
			else if (mirror)
				pg_atomic_fetch_add_u64(&e->n_mirror, 1);
			else
				pg_atomic_fetch_add_u64(&e->n_heap, 1);
			e->last_reason = reason;
			e->last_mirror = mirror;
			strlcpy(e->last_detail, qs_last.detail, sizeof(e->last_detail));
		}
		else
			pg_atomic_fetch_add_u64(&qs_shared->dropped, 1);
		LWLockRelease(qs_shared->lock);
	}
}

static QsDecisionCache *
qs_cache_get(uint64 queryid)
{
	QsDecisionCache *c;

	if (queryid == 0 || qs_decision_hash == NULL)
		return NULL;
	c = hash_search(qs_decision_hash, &queryid, HASH_FIND, NULL);
	if (c == NULL)
		return NULL;
	if (c->generation != qs_generation ||
		(c->expires != 0 && c->expires < GetCurrentTimestamp()))
	{
		hash_search(qs_decision_hash, &queryid, HASH_REMOVE, NULL);
		return NULL;
	}
	return c;
}

static QsDecisionCache *
qs_cache_put(uint64 queryid)
{
	QsDecisionCache *c;
	bool		found;

	if (queryid == 0 || qs_decision_hash == NULL)
		return NULL;
	if (hash_get_num_entries(qs_decision_hash) > 4096)
	{
		HASH_SEQ_STATUS seq;

		hash_seq_init(&seq, qs_decision_hash);
		while ((c = hash_seq_search(&seq)) != NULL)
			hash_search(qs_decision_hash, &c->queryid, HASH_REMOVE, NULL);
	}
	c = hash_search(qs_decision_hash, &queryid, HASH_ENTER, &found);
	if (!found || c->generation != qs_generation)
	{
		c->generation = qs_generation;
		c->negative = false;
		c->no_params = false;
		c->expires = 0;
		c->detail[0] = '\0';
	}
	return c;
}

/* ttl > 0: for that many seconds; ttl < 0: until anything changes; 0: not at all */
static void
qs_cache_negative(uint64 queryid, QsReason reason, const char *detail, int ttl)
{
	QsDecisionCache *c;

	if (ttl == 0 || (c = qs_cache_put(queryid)) == NULL)
		return;
	c->negative = true;
	c->reason = reason;
	c->expires = ttl > 0 ? TimestampTzPlusMilliseconds(GetCurrentTimestamp(), (int64) ttl * 1000) : 0;
	strlcpy(c->detail, detail ? detail : "", sizeof(c->detail));
}

/* ---------------------------------------------------------------- the cost gate */

typedef struct QsCost
{
	PlannedStmt *stmt;
	double		rows;			/* estimated rows read from mirrored relations */
	double		max_scan_rows;
} QsCost;

static void
qs_cost_walk(Plan *plan, double fraction, double loops, QsCost *c)
{
	ListCell   *lc;
	double		childfrac = fraction;

	if (plan == NULL)
		return;
	check_stack_depth();
	switch (nodeTag(plan))
	{
		case T_SeqScan:
		case T_SampleScan:
		case T_IndexScan:
		case T_IndexOnlyScan:
		case T_BitmapHeapScan:
		case T_TidScan:
		case T_TidRangeScan:
			{
				Index		rti = ((Scan *) plan)->scanrelid;

				if (rti > 0 && rti <= list_length(c->stmt->rtable))
				{
					RangeTblEntry *rte = rt_fetch(rti, c->stmt->rtable);

					if (rte->rtekind == RTE_RELATION && qs_mirror_lookup(rte->relid))
					{
						double		r = plan->plan_rows * fraction * loops;

						c->rows += r;
						c->max_scan_rows = Max(c->max_scan_rows, plan->plan_rows);
					}
				}
				return;			/* a bitmap's index scans are the same rows */
			}
		case T_Limit:

			/*
			 * A scan under a Limit is labelled with the whole table but
			 * stops early, unless something between them has to read all of
			 * its input first.
			 */
			if (plan->lefttree && plan->lefttree->plan_rows > 0)
				childfrac = fraction * Min(1.0, plan->plan_rows / plan->lefttree->plan_rows);
			break;
		case T_Sort:
		case T_IncrementalSort:
		case T_Agg:
		case T_Hash:
		case T_Material:
		case T_WindowAgg:
		case T_SetOp:
		case T_Unique:
		case T_Group:
		case T_Memoize:
			childfrac = 1.0;
			break;
		case T_Append:
			foreach(lc, ((Append *) plan)->appendplans)
				qs_cost_walk((Plan *) lfirst(lc), childfrac, loops, c);
			break;
		case T_MergeAppend:
			foreach(lc, ((MergeAppend *) plan)->mergeplans)
				qs_cost_walk((Plan *) lfirst(lc), childfrac, loops, c);
			break;
		case T_SubqueryScan:
			qs_cost_walk(((SubqueryScan *) plan)->subplan, childfrac, loops, c);
			break;
		case T_CustomScan:
			foreach(lc, ((CustomScan *) plan)->custom_plans)
				qs_cost_walk((Plan *) lfirst(lc), childfrac, loops, c);
			break;
		default:
			break;
	}
	if (IsA(plan, NestLoop))
	{
		qs_cost_walk(plan->lefttree, childfrac, loops, c);
		qs_cost_walk(plan->righttree, 1.0, loops * Max(1.0, plan->lefttree ? plan->lefttree->plan_rows * childfrac : 1.0), c);
	}
	else
	{
		qs_cost_walk(plan->lefttree, childfrac, loops, c);
		qs_cost_walk(plan->righttree, IsA(plan, HashJoin) ? 1.0 : childfrac, loops, c);
	}
}

static void
qs_cost(PlannedStmt *stmt, QsCost *c)
{
	ListCell   *lc;

	c->stmt = stmt;
	c->rows = 0;
	c->max_scan_rows = 0;
	qs_cost_walk(stmt->planTree, 1.0, 1.0, c);
	foreach(lc, stmt->subplans)
		qs_cost_walk((Plan *) lfirst(lc), 1.0, 1.0, c);
}

/* ---------------------------------------------------------------- join domain completeness */

/*
 * Whether this node reports the join domain column of the heap complete, and its epoch if
 * so (epoch may be NULL). An absent column is not complete: that is also what a node that
 * has never been told, or was restarted, says.
 */
static bool
qs_join_complete_now(Oid relid, const char *column, uint64 *epoch)
{
	QsJoinKey	key;
	QsJoinEntry *e;
	bool		ok;

	if (!qs_shared || !qs_join_hash)
		return false;
	memset(&key, 0, sizeof(key));
	key.dbid = MyDatabaseId;
	key.relid = relid;
	strlcpy(key.column, column, sizeof(key.column));
	LWLockAcquire(qs_shared->lock, LW_SHARED);
	e = hash_search(qs_join_hash, &key, HASH_FIND, NULL);
	ok = (e != NULL);
	if (ok && epoch)
		*epoch = e->epoch;
	LWLockRelease(qs_shared->lock);
	return ok;
}

/*
 * A scan that compared join columns checks them again before it hands on each row, and at
 * the end of its rows. The shared counter is read first, so a report made after that read
 * is seen by the next check: when the counter has not moved there is nothing to look at.
 * A column that is no longer complete, or was reported again since the scan began, is an
 * error. The rows that were already returned were read from complete companions; the next
 * row may not be, so the statement stops rather than give it.
 */
static void
qs_join_recheck(List *seen, uint64 *seen_gen)
{
	uint64		gen = pg_atomic_read_u64(&qs_shared->join_gen);
	ListCell   *lc;

	if (gen == *seen_gen)
		return;
	foreach(lc, seen)
	{
		QsJoinSeen *j = (QsJoinSeen *) lfirst(lc);
		uint64		epoch = 0;

		if (!qs_join_complete_now(j->relid, j->column, &epoch) || epoch != j->epoch)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("a join domain column changed while this statement ran"),
					 errhint("The statement can be run again.")));
	}
	*seen_gen = gen;
}

/* ---------------------------------------------------------------- freshness */

/*
 * Whether a "starting" mark is still a promise that a report is coming: it was set
 * less than QS_STARTING_WINDOW_MS ago on this server's clock. A clock that went back
 * is not a promise either.
 */
static bool
qs_starting_now(const QsLsnEntry *e)
{
	TimestampTz now = GetCurrentTimestamp();

	return e->starting && now >= e->at && !TimestampDifferenceExceeds(e->at, now, QS_STARTING_WINDOW_MS);
}

static XLogRecPtr
qs_reported_lsn(Oid relid, bool *blocked, bool *unvouched, bool *starting, XLogRecPtr *last)
{
	QsLsnKey	key;
	QsLsnEntry *e;
	XLogRecPtr	lsn = InvalidXLogRecPtr;

	*blocked = false;
	*unvouched = false;
	*starting = false;
	*last = InvalidXLogRecPtr;
	if (!qs_shared)
		return lsn;
	memset(&key, 0, sizeof(key));
	key.dbid = MyDatabaseId;
	key.relid = relid;
	LWLockAcquire(qs_shared->lock, LW_SHARED);
	e = hash_search(qs_lsn_hash, &key, HASH_FIND, NULL);
	if (e)
	{
		lsn = e->lsn;
		*last = e->last;
		/*
		 * 0/0 was reported: whoever writes the mirror on this node says not to read
		 * it. A starting mark that has run out is the same thing: nothing has
		 * reported for it in the window, so it is not waited for.
		 */
		*starting = qs_starting_now(e);
		*blocked = (lsn == InvalidXLogRecPtr) && !*starting;
		/* made in another role or on another timeline: it vouches for nothing here */
		*unvouched = !qs_report_vouches(e);
	}
	LWLockRelease(qs_shared->lock);
	return lsn;
}

static XLogRecPtr
qs_current_lsn(void)
{
	/*
	 * What a statement starting now can see on this node. On a standby that is
	 * what has been replayed. On a primary every commit a snapshot can see has
	 * its commit record inserted (an asynchronous commit need not be flushed),
	 * so the insert position bounds it.
	 *
	 * On a standby it is the replay END (GetCurrentReplayRecPtr), not the last
	 * record whose redo returned (GetXLogReplayRecPtr). A commit becomes visible
	 * to snapshots inside its own redo (the transaction is expired from the
	 * known-xids before the rest of the redo: invalidations, locks, and the
	 * unlinking of dropped relation files). So while that redo runs, a heap
	 * snapshot can see the commit while GetXLogReplayRecPtr is still below the
	 * commit's end. A mirror routed at the lower position would then lack a
	 * commit the heap already showed, which is an older answer. The mirror only
	 * holds a commit once replay has passed its end (replaygate.go), so at the
	 * replay end the statement waits for the mirror rather than reading past it.
	 */
	return RecoveryInProgress() ? GetCurrentReplayRecPtr(NULL) : GetXLogInsertRecPtr();
}

/*
 * What a mirror's applied LSN is on this node for the statement, and why there is
 * none. This is the ONE accessor: the read path, the gate, the execution check and
 * quicksilver.mirror_status() all take their LSN here, so they cannot disagree
 * about one mirror (mirror_status used to read it twice, once for the column and
 * once inside the freshness check).
 */
static XLogRecPtr
qs_applied_at(QsMirror *m, QsApplied *st, XLogRecPtr *last)
{
	bool		blocked;
	bool		unvouched;
	bool		starting;
	XLogRecPtr	r;

	*last = InvalidXLogRecPtr;
	if (qs_xact_pinned)
	{
		int			i;

		/* a promotion inside this transaction voids what was pinned under the old role */
		if (qs_pin_recovery != RecoveryInProgress() || qs_pin_tli != qs_node_tli())
		{
			*st = QS_APPLIED_UNVOUCHED;
			return InvalidXLogRecPtr;
		}
		for (i = 0; i < qs_npins; i++)
			if (qs_pins[i].heap == m->heap)
			{
				*st = qs_pins[i].lsn == InvalidXLogRecPtr ? QS_APPLIED_UNPINNED : QS_APPLIED_OK;
				*last = qs_pins[i].last;
				return qs_pins[i].lsn;
			}
		*st = QS_APPLIED_UNPINNED;	/* registered after this transaction's snapshot was fixed */
		return InvalidXLogRecPtr;
	}
	r = qs_reported_lsn(m->heap, &blocked, &unvouched, &starting, last);

	/*
	 * A report made in another role or timeline is not this node's answer, and
	 * neither is the registry's column below: the report is the only thing that
	 * vouches for a mirror on a node.
	 */
	if (unvouched)
	{
		*st = QS_APPLIED_UNVOUCHED;
		return InvalidXLogRecPtr;
	}
	/*
	 * The registry's column is the same on every node and each node has its
	 * own mirror: a report of 0/0 here (halted, being rebuilt, not published)
	 * is this node's answer and the column does not overrule it. The column is
	 * not stamped with a role, so it vouches only on a standby, the node a
	 * sidecar feeds; on a primary the mirror is the node's own report
	 * (validate/real/primary_report.sh).
	 */
	if (blocked)
	{
		*st = QS_APPLIED_BLOCKED;
		return InvalidXLogRecPtr;
	}
	/*
	 * A sidecar that has just started: no LSN yet, and one is coming. It is not a
	 * reason to read anything (the registry's column does not overrule it either),
	 * only to wait for the report (qs_gate).
	 */
	if (starting)
	{
		*st = QS_APPLIED_STARTING;
		return InvalidXLogRecPtr;
	}
	if (!RecoveryInProgress())
	{
		*st = r == InvalidXLogRecPtr ? QS_APPLIED_NONE : QS_APPLIED_OK;
		return r;
	}
	/*
	 * The registry's durable copy can be ahead of the report. What it vouches for is
	 * not the report's last change, so the report's bound does not stand for it.
	 */
	if (m->table_lsn > r)
	{
		r = m->table_lsn;
		*last = InvalidXLogRecPtr;
	}
	*st = r == InvalidXLogRecPtr ? QS_APPLIED_NONE : QS_APPLIED_OK;
	return r;
}

/*
 * The reason a mirror that failed the freshness check is given. A node that is not
 * a standby has no sidecar feeding its mirror, so a report made in recovery that
 * is no longer vouched for is the promoted node's case (Item F): the reason says
 * that, and keeps the detail of why. Anything else keeps the generic reason, which
 * is the answer on a node that never had a feed.
 */
static QsReason
qs_stale_reason(char *why, size_t whylen, QsApplied st)
{
	if (!RecoveryInProgress() && st == QS_APPLIED_UNVOUCHED)
	{
		char		was[512];

		strlcpy(was, why, sizeof(was));
		snprintf(why, whylen, "this node is not a standby: its mirror is no longer fed (%s)", was);
		return QR_NOT_STANDBY;
	}
	return QR_STALE;
}

/*
 * The freshness check, given the LSN and state qs_applied_at returned for it.
 * The role check is in qs_applied_at (a report from another role is unvouched
 * whatever the bound says), so the bound below only ever sees a vouched LSN.
 */
static bool
qs_fresh_at(QsMirror *m, XLogRecPtr applied, XLogRecPtr last, QsApplied st, XLogRecPtr now, char *why, size_t whylen)
{
	int64		bound = m->max_lag >= 0 ? m->max_lag : (int64) qs_max_lag_kb * 1024;

	if (applied == InvalidXLogRecPtr)
	{
		switch (st)
		{
			case QS_APPLIED_UNVOUCHED:
				snprintf(why, whylen, "%s: its report on this node was made in another role or on another timeline; it is not vouched for until the sidecar reports again",
						 m->heapname);
				break;
			case QS_APPLIED_BLOCKED:
				snprintf(why, whylen, "%s: its mirror on this node is reported unreadable (halted, rebuilding or not published)",
						 m->heapname);
				break;
			case QS_APPLIED_UNPINNED:
				snprintf(why, whylen, "%s: nothing was reported for it when this transaction's lake snapshot was fixed",
						 m->heapname);
				break;
			case QS_APPLIED_STARTING:
				snprintf(why, whylen, "%s: its sidecar on this node is starting and has not reported yet",
						 m->heapname);
				break;
			default:
				snprintf(why, whylen, "%s: no applied LSN has been reported", m->heapname);
				break;
		}
		return false;
	}

	/*
	 * The upper bound. On a standby the mirror is at or before this node's
	 * replay position (the sidecar holds commits back until the standby has
	 * replayed them, QS_GATE_ON_REPLAY), and a statement that can see `now`
	 * must not read what is past it: that is the heap's answer at `now`, not
	 * the mirror's. A mirror that is ahead of this statement's position goes to
	 * the heap, as the lower bound below does for one that is behind.
	 *
	 * Only on a standby. A primary has no sidecar and no replay position: its
	 * `now` is the insert position, and a report vouched for it (the regression
	 * harness, validate/real/primary_report.sh) is not a claim about replay.
	 */
	/*
	 * Past this statement's position the mirror holds commits the statement cannot see,
	 * unless none of them changes this table: the report says where the table's last
	 * change is (`last`), and a mirror whose last change for the table is at or before
	 * the position holds exactly the table as the statement sees it. A report without
	 * `last` vouches for exactly `applied` (the rule before the third argument existed).
	 */
	if (RecoveryInProgress() && applied > now && (last == InvalidXLogRecPtr || last > now))
	{
		if (last == InvalidXLogRecPtr)
			snprintf(why, whylen, "%s: mirror is at %X/%X, past what this node has replayed (%X/%X): this statement reads the heap",
					 m->heapname, LSN_FORMAT_ARGS(applied), LSN_FORMAT_ARGS(now));
		else
			snprintf(why, whylen, "%s: mirror is at %X/%X, and its last change to the table is at %X/%X, past what this node has replayed (%X/%X): this statement reads the heap",
					 m->heapname, LSN_FORMAT_ARGS(applied), LSN_FORMAT_ARGS(last), LSN_FORMAT_ARGS(now));
		return false;
	}
	if (qs_min_applied_lsn != InvalidXLogRecPtr && applied < qs_min_applied_lsn)
	{
		snprintf(why, whylen, "%s: mirror is at %X/%X, quicksilver.min_applied_lsn asks for %X/%X",
				 m->heapname, LSN_FORMAT_ARGS(applied), LSN_FORMAT_ARGS(qs_min_applied_lsn));
		return false;
	}
	if (now > applied && (int64) (now - applied) > bound)
	{
		if (bound == 0)
			snprintf(why, whylen, "%s: mirror is at %X/%X, this node is at %X/%X (" INT64_FORMAT " WAL bytes behind; quicksilver.max_lag = 0 routes only a mirror that has caught up)",
					 m->heapname, LSN_FORMAT_ARGS(applied), LSN_FORMAT_ARGS(now), (int64) (now - applied));
		else
			snprintf(why, whylen, "%s: mirror is " INT64_FORMAT " WAL bytes behind, over " INT64_FORMAT,
					 m->heapname, (int64) (now - applied), bound);
		return false;
	}
	return true;
}

/*
 * Fix what this transaction believes about every mirror. Called with the
 * registry current, immediately before DuckDB is first given anything to do
 * in the transaction.
 */
static void
qs_pin(void)
{
	HASH_SEQ_STATUS seq;
	QsMirror   *m;
	int			n = 0;

	if (qs_xact_pinned || qs_mirror_hash == NULL)
		return;
	if (hash_get_num_entries(qs_mirror_hash) > qs_pins_cap)
	{
		qs_pins_cap = hash_get_num_entries(qs_mirror_hash) + 16;
		if (qs_pins)
			pfree(qs_pins);
		qs_pins = MemoryContextAlloc(TopMemoryContext, sizeof(QsPin) * qs_pins_cap);
	}
	hash_seq_init(&seq, qs_mirror_hash);
	while ((m = hash_seq_search(&seq)) != NULL)
	{
		QsApplied	st;
		XLogRecPtr	last;

		if (n >= qs_pins_cap)
		{
			hash_seq_term(&seq);
			break;
		}
		qs_pins[n].heap = m->heap;
		qs_pins[n].lsn = qs_applied_at(m, &st, &last);	/* live: not pinned yet */
		qs_pins[n].last = last;
		n++;
	}
	qs_npins = n;
	qs_pin_recovery = RecoveryInProgress();
	qs_pin_tli = qs_node_tli();
	qs_xact_pinned = true;
}

static void
qs_xact_cb(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
		qs_retire_sweep();
	switch (event)
	{
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			qs_xact_pinned = false;
			qs_npins = 0;
			qs_gated_plan = NULL;
			qs_gated_lxid = InvalidLocalTransactionId;
			qs_duck_foreign = false;
			qs_duck_used = false;
			if (event == XACT_EVENT_ABORT)
			{
				qs_elev_abort();
				/* DuckDB rolled back with us: an attachment made in this transaction is gone */
				if (qs_attach_open)
					qs_lakes_attached = false;
				/* and a mirror node that was never ended has left its result open */
				if (qs_mirror_live > 0)
					qs_duck_dirty = true;
			}
			qs_attach_open = false;
			qs_mirror_live = 0;
			break;
		default:
			break;
	}
}

/*
 * How long a statement may wait for its mirror, in milliseconds.
 *
 * Waiting is worth something only in proportion to what routing saves, and
 * what routing saves is bounded by what the heap plan would have taken. So
 * the wait is bounded by a fraction of that (quicksilver.freshness_wait_fraction
 * of the plan's cost, turned into time by quicksilver.ms_per_cost_unit, which is
 * deliberately low: an under-estimate of the heap waits less) and by an
 * absolute cap (quicksilver.freshness_wait_max). A statement that is cheap
 * on the heap does not wait; one that would take seconds waits long enough
 * for a mirror that is a few hundred milliseconds behind.
 * quicksilver.freshness_wait is a floor, for a session that wants a wait
 * whatever the cost.
 */
static int
qs_wait_budget(double cost)
{
	double		ms = (double) qs_fresh_wait_ms;

	if (qs_wait_fraction > 0 && qs_wait_max_ms > 0 && cost > 0)
	{
		double		est = cost * qs_ms_per_cost_unit * qs_wait_fraction;

		if (est > (double) qs_wait_max_ms)
			est = (double) qs_wait_max_ms;
		if (est > ms)
			ms = est;
	}
	return (int) ms;
}

static double qs_waited_ms = 0;	/* by the last qs_gate */

/*
 * Is recovery on this standby standing still because of somebody's query?
 *
 * The startup process says what it is waiting for like any other process:
 * a heavyweight lock (an ACCESS EXCLUSIVE lock taken on the primary, against
 * the ACCESS SHARE lock a reader holds), a buffer pin, or the end of the
 * grace period it gives the queries whose snapshots stop it from replaying a
 * cleanup record. Its PGPROC is found once (through the backend status
 * array, which knows which process is the startup process) and looked at
 * without a lock: a stale read costs one more turn of the loop.
 */
static bool
qs_recovery_blocked(void)
{
	static PGPROC *startup = NULL;
	static int	startup_pid = 0;
	uint32		w;

	if (startup == NULL || startup->pid != startup_pid)
	{
		int			n = pgstat_fetch_stat_numbackends();
		int			i;

		startup = NULL;
		for (i = 1; i <= n; i++)
		{
			LocalPgBackendStatus *be = pgstat_get_local_beentry_by_index(i);

			if (be && be->backendStatus.st_backendType == B_STARTUP)
			{
				startup_pid = be->backendStatus.st_procpid;
				startup = AuxiliaryPidGetProc(startup_pid);
				break;
			}
		}
		pgstat_clear_backend_activity_snapshot();
		if (startup == NULL)
			return false;
	}
	w = startup->wait_event_info;
	return (w & 0xFF000000) == PG_WAIT_LOCK || (w & 0xFF000000) == PG_WAIT_BUFFERPIN ||
		w == WAIT_EVENT_RECOVERY_CONFLICT_SNAPSHOT || w == WAIT_EVENT_RECOVERY_CONFLICT_TABLESPACE;
}

/*
 * Are these mirrors (heap OIDs) fresh enough for a statement that can see up
 * to `now` on this node? Returns -1 if so, else the reason with `why` filled.
 *
 * A mirror that is behind is given qs_wait_budget(cost) to catch up, but only
 * while the transaction's lake snapshot is not fixed yet: after that, what
 * the sidecar reports is no longer about what would be read. `reload` is for
 * a caller that holds no pointer into the registry cache.
 *
 * The wait sleeps on a condition variable that quicksilver.report_applied_lsn
 * broadcasts, so it ends with the report that satisfies it and reads the
 * newest position there is; it is interruptible (cancel, statement_timeout,
 * a recovery conflict all end it).
 *
 * It is made while the statement holds what a statement holds: its snapshot
 * and its relation locks. On a standby both can stand in the way of replay.
 * Two things bound that. The budget is a fraction of what the statement would
 * have held them for on the heap anyway. And the wait is given up as soon as
 * the startup process is seen waiting for a lock, a buffer pin or a
 * conflicting snapshot: whoever is in its way, this statement stops being a
 * candidate at once and goes on to the heap, where it ends like any other.
 */
static int
qs_gate(List *heaps, XLogRecPtr now, bool reload, bool may_wait, double cost, char *why, size_t whylen)
{
	static uint32 wait_event = 0;
	TimestampTz start = 0;
	int			budget = -1;
	bool		sleeping = false;
	int			state;

	qs_waited_ms = 0;
	for (;;)
	{
		ListCell   *lc;
		bool		can_wait = !qs_xact_pinned;
		TimestampTz ts;
		long		elapsed;

		state = -1;
		if (reload)
			qs_ensure_loaded();
		foreach(lc, heaps)
		{
			QsMirror   *m = qs_mirror_lookup(lfirst_oid(lc));

			if (m == NULL || !m->usable)
			{
				state = QR_NOT_MIRRORED;
				strlcpy(why, "the mirror is no longer registered", whylen);
				can_wait = false;
			}
			else
			{
				QsApplied	st;
				XLogRecPtr	last;
				XLogRecPtr	applied = qs_applied_at(m, &st, &last);

				if (!qs_fresh_at(m, applied, last, st, now, why, whylen))
				{
					state = qs_stale_reason(why, whylen, st);
					/*
					 * Nobody is going to report an LSN for it in the next few
					 * milliseconds, or it is past this statement's position: a
					 * report that is ahead of it does not come back down, so
					 * waiting cannot help (the heap answers). Nor does a node
					 * that is not a standby catch up: nothing feeds it.
					 */
					if ((applied == InvalidXLogRecPtr && st != QS_APPLIED_STARTING) ||
						applied > now || !RecoveryInProgress())
						can_wait = false;
				}
			}
			if (state >= 0)
				break;
		}
		if (state < 0 || !can_wait || qs_shared == NULL)
			break;
		ts = GetCurrentTimestamp();
		if (budget < 0)
		{
			budget = qs_wait_budget(cost);
			/*
			 * The snapshot is held while we sleep, and is not released or
			 * replaced: the planner and an executor's start hold the portal's
			 * snapshot, and PostgreSQL requires that one to stay the active
			 * one (docs/40, "What the wait costs"). The wait only delays the
			 * statement; the snapshot it will read is the one it already has,
			 * and R (the position it must reach) is fixed, so the mirror
			 * catching up to R is enough. No wait inside a subtransaction.
			 */
			if (!may_wait || IsSubTransaction() || GetCurrentTransactionNestLevel() != 1)
				budget = 0;
			if (budget <= 0)
				break;
			if (wait_event == 0)
				wait_event = WaitEventExtensionNew("QuicksilverFreshness");
			start = ts;
			/* registered before the next look, so that no report is missed */
			ConditionVariablePrepareToSleep(&qs_shared->reported);
			sleeping = true;
			continue;
		}
		elapsed = (long) ((ts - start) / 1000);
		qs_waited_ms = (double) (ts - start) / 1000.0;
		if (elapsed >= budget)
			break;
		if (RecoveryInProgress() && qs_recovery_blocked())
		{
			strlcat(why, "; not waiting: recovery on this standby is waiting on a conflict", whylen);
			break;
		}
		CHECK_FOR_INTERRUPTS();
		(void) ConditionVariableTimedSleep(&qs_shared->reported, Min((long) budget - elapsed, 5L), wait_event);
	}
	if (sleeping)
		ConditionVariableCancelSleep();
	return state;
}

/* ---------------------------------------------------------------- the session's state */

/*
 * States in which the mirror is not asked. Checked when the statement is
 * planned and again when a routed plan starts executing: a parameterless
 * prepared statement keeps its plan, and may be executed later inside a
 * transaction block, a savepoint or a function.
 */
static int
qs_state_blocks(const char **detail)
{
	*detail = NULL;
	if (qs_nesting > 0 || IsParallelWorker())
		return QR_NESTED;
	if (IsSubTransaction())
	{
		*detail = "in a subtransaction (savepoint): pg_duckdb refuses";
		return QR_XACT_BLOCK;
	}

	/*
	 * REPEATABLE READ and SERIALIZABLE read one snapshot for the whole
	 * transaction. The lake has snapshots of its own, taken when the sidecar
	 * publishes, and none of them is the transaction's: a routed read there
	 * could show a commit that the transaction's next heap read does not.
	 * READ COMMITTED takes a new snapshot for every statement, and a routed
	 * statement reads a lake snapshot that has reached everything visible
	 * when the statement started (strict freshness), in a DuckDB transaction
	 * of its own: the same rule, statement by statement.
	 */
	if (IsolationUsesXactSnapshot())
	{
		*detail = "the mirror cannot read the transaction's snapshot";
		return QR_ISOLATION;
	}

	/*
	 * A transaction that has an xid has written, or is about to: the mirror
	 * is built from committed changes and cannot show it its own. Whatever
	 * quicksilver.route_in_transaction says. The three conditions of `safe`
	 * (READ COMMITTED, no xid, no subtransaction) are the checks above and
	 * apply to every setting but off.
	 */
	if (TransactionIdIsValid(GetTopTransactionIdIfAny()))
	{
		*detail = "the transaction has written; the mirror cannot see its uncommitted changes";
		return QR_XACT_BLOCK;
	}
	if (qs_in_block())
	{
		if (qs_route_in_xact == QS_XACT_OFF)
		{
			*detail = "quicksilver.route_in_transaction is off";
			return QR_XACT_BLOCK;
		}
		if (qs_duck_foreign)
		{
			*detail = "the transaction has used DuckDB directly: its DuckDB transaction is not the router's to end";
			return QR_XACT_BLOCK;
		}
	}
	return -1;
}

/* ---------------------------------------------------------------- building the mirror's statement */

typedef struct QsSubst
{
	ParamListInfo params;
	bool		failed;
	Oid			blocked;		/* a relation the mirror's statement needs that could not be locked without waiting */
	bool		companions;		/* keep the join domain companions in the subqueries (qs_join_candidates) */
} QsSubst;

/*
 * Locks every relation the substituted subquery names, the mirror view it came through included,
 * without waiting. Returns the first one that could not be locked (InvalidOid when all could). The
 * statement's own heap relation is locked by the parser already. A mirror view is locked by whoever
 * replays its DROP (AccessExclusiveLock) while it waits for the heap, so a wait here is a cycle
 * (docs/40, "Lock order"): the statement is answered by the heap instead.
 */
static Oid
qs_lock_query(Query *q)
{
	ListCell   *lc;

	foreach(lc, q->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		Oid			blocked = InvalidOid;

		if (rte->rtekind == RTE_RELATION)
		{
			if (!ConditionalLockRelationOid(rte->relid, rte->rellockmode ? rte->rellockmode : AccessShareLock))
				blocked = rte->relid;
		}
		else if (rte->rtekind == RTE_SUBQUERY)
		{
			if (OidIsValid(rte->relid) && !ConditionalLockRelationOid(rte->relid, AccessShareLock))
				blocked = rte->relid;
			else if (rte->subquery)
				blocked = qs_lock_query(rte->subquery);
		}
		if (OidIsValid(blocked))
			return blocked;
	}
	foreach(lc, q->cteList)
	{
		Oid			blocked = qs_lock_query(castNode(Query, lfirst_node(CommonTableExpr, lc)->ctequery));

		if (OidIsValid(blocked))
			return blocked;
	}
	return InvalidOid;
}

/* every relation a (rewritten) statement names, views it came through included */
static bool
qs_relids_walker(Node *node, void *context)
{
	List	  **relids = (List **) context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		ListCell   *lc;

		foreach(lc, ((Query *) node)->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if ((rte->rtekind == RTE_RELATION || rte->rtekind == RTE_SUBQUERY) && OidIsValid(rte->relid))
				*relids = list_append_unique_oid(*relids, rte->relid);
		}
		return query_tree_walker((Query *) node, qs_relids_walker, context, 0);
	}
	return expression_tree_walker(node, qs_relids_walker, context);
}

static bool qs_subst_walker(Node *node, void *context);

/* the whole mirror subquery, copied: the fallback when only some of its columns can be kept */
static Query *
qs_whole_subquery(Query *sq)
{
	qs_work.targets_copied += list_length(sq->targetList);
	return copyObject(sq);
}

/*
 * The Vars of one range table entry in a query tree: the ones that name it at each level (levelsup
 * counts the subqueries between). With a map, they are renumbered instead of collected.
 */
typedef struct QsTrim
{
	int			rti;			/* the entry's index in the query that holds it */
	int			levelsup;		/* query levels between the walk and that query */
	int			natts;			/* the mirror subquery's width, for the renumbering */
	Bitmapset  *attnos;			/* the columns read (collect mode) */
	int		   *map;			/* old attno -> new attno (renumber mode) */
	bool		unsafe;			/* a whole-row reference, or a kind of entry this does not follow */
} QsTrim;

/*
 * One column reference to the mirror: collected (collect mode) or renumbered (map mode). A column
 * outside the subquery's width, or one the map did not keep, makes the walk unsafe.
 */
static void
qs_trim_attno(AttrNumber *attno, QsTrim *t)
{
	if (*attno <= 0 || *attno > t->natts)
		t->unsafe = true;
	else if (t->map != NULL)
	{
		if (t->map[*attno] <= 0)
			t->unsafe = true;
		else
			*attno = t->map[*attno];
	}
	else
		t->attnos = bms_add_member(t->attnos, *attno);
}

static bool
qs_trim_walker(Node *node, void *context)
{
	QsTrim	   *t = (QsTrim *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		qs_work.vars_walked++;
		if ((int) v->varlevelsup == t->levelsup)
		{
			/*
			 * The Var's own column, and its syntactic one: a Var that reads the mirror through a join
			 * has varno = the join and varnosyn = the mirror, so both are checked on their own.
			 */
			if (v->varno == t->rti)
				qs_trim_attno(&v->varattno, t);
			if (v->varnosyn == t->rti && v->varattnosyn > 0)
				qs_trim_attno(&v->varattnosyn, t);
		}
		return false;
	}
	if (IsA(node, Query))
	{
		bool		r;

		t->levelsup++;
		r = query_tree_walker((Query *) node, qs_trim_walker, t, QTW_EXAMINE_RTES_BEFORE);
		t->levelsup--;
		return r;
	}
	if (IsA(node, RangeTblEntry))
	{
		/* range_table_walker has walked the entry's subquery, join aliases, functions and values */
		RangeTblEntry *r = (RangeTblEntry *) node;

		switch (r->rtekind)
		{
			case RTE_RELATION:
				if (r->tablesample != NULL)
					t->unsafe = true;
				break;
			case RTE_SUBQUERY:
			case RTE_JOIN:
			case RTE_FUNCTION:
			case RTE_VALUES:
			case RTE_CTE:
			case RTE_NAMEDTUPLESTORE:
			case RTE_RESULT:
				break;
			default:
				t->unsafe = true;
				break;
		}
		return false;
	}
	return expression_tree_walker(node, qs_trim_walker, t);
}

/*
 * The subquery a mirror relation is replaced by, for the statement q that reads it at rti. Only the
 * columns the statement reads are copied and kept (renumbered, with the Vars that read them): pg_duckdb
 * writes this subquery into DuckDB's SQL each time the statement runs, and DuckDB binds all of it,
 * so a thousand-column table cost milliseconds per statement. A statement that reads no column
 * (count(*)) keeps the first. A table with join-domain companions is trimmed too, unless the statement
 * uses their rewrite (the companions are referenced by position there). A statement with a JOIN keeps the
 * whole subquery: its joinaliasvars name every column of each input (see qs_mirror_subquery). Any other
 * shape, or a whole-row reference, takes the whole subquery.
 */
static Query *
qs_mirror_subquery(QsMirror *m, Query *q, int rti, RangeTblEntry *rte, bool companions)
{
	Query	   *sq = m->subquery;
	QsTrim		t;
	Query		shell;
	Query	   *out;
	ListCell   *lc;
	List	   *eref_names = NIL;
	int		   *map;
	int			idx = 0;
	int			n = 0;

	/*
	 * The join-domain companions follow the heap's columns in the subquery. The rewrite of a join
	 * compares them by their position in it (qs_join_apply), and the statements that use the rewrite
	 * keep the subquery whole. Otherwise they are not referenced, and the subquery is trimmed to the
	 * heap's columns like any other.
	 */
	if (m->joins != NIL && companions)
		return qs_whole_subquery(sq);
	if (sq->targetList == NIL || list_length(sq->targetList) != m->natts + list_length(m->joins) ||
		sq->distinctClause != NIL || sq->groupClause != NIL || sq->havingQual != NULL ||
		sq->sortClause != NIL || sq->limitCount != NULL || sq->limitOffset != NULL ||
		sq->setOperations != NULL || sq->hasAggs || sq->hasWindowFuncs || sq->hasTargetSRFs ||
		sq->hasDistinctOn || sq->rowMarks != NIL || sq->commandType != CMD_SELECT ||
		(rte->alias != NULL && rte->alias->colnames != NIL) ||
		rte->eref == NULL || list_length(rte->eref->colnames) != m->natts)
		return qs_whole_subquery(sq);

	/*
	 * A join of the statement names its inputs' columns by number (joinleftcols, joinrightcols), and
	 * its joinaliasvars carry one Var for every column of each input, used or not: a join keeps the
	 * whole subquery, so none of them is renumbered and no column is judged unread by the walk.
	 */
	foreach(lc, q->rtable)
	{
		if (((RangeTblEntry *) lfirst(lc))->rtekind == RTE_JOIN)
			return qs_whole_subquery(sq);
	}

	memset(&t, 0, sizeof(t));
	t.rti = rti;
	t.natts = m->natts;
	query_tree_walker(q, qs_trim_walker, &t, QTW_EXAMINE_RTES_BEFORE);
	if (t.unsafe)
		return qs_whole_subquery(sq);

	/* old attno -> new attno for the columns read, in order; none read keeps the first */
	map = palloc0(sizeof(int) * (m->natts + 1));
	for (idx = 1; idx <= m->natts; idx++)
		if (bms_is_member(idx, t.attnos))
			map[idx] = ++n;
	if (n == 0)
		map[1] = ++n;

	/* the same query without its target list, then the kept entries copied one by one */
	shell = *sq;
	shell.targetList = NIL;
	out = copyObject(&shell);
	idx = 0;
	n = 0;
	foreach(lc, sq->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		idx++;
		/* the companions (after the heap's columns) are not in the map: they are not copied */
		if (idx <= m->natts && map[idx] > 0)
		{
			TargetEntry *ne = copyObject(tle);

			ne->resno = ++n;
			out->targetList = lappend(out->targetList, ne);
			eref_names = lappend(eref_names, copyObject(list_nth(rte->eref->colnames, idx - 1)));
		}
	}

	t.map = map;
	t.levelsup = 0;
	t.unsafe = false;
	query_tree_walker(q, qs_trim_walker, &t, QTW_EXAMINE_RTES_BEFORE);
	if (t.unsafe)
		elog(ERROR, "quicksilver: a mirror column reference changed between the scans of one statement");
	{
		Alias	   *a = copyObject(rte->eref);

		a->colnames = eref_names;
		rte->eref = a;
	}
	qs_work.targets_copied += n;
	return out;
}

static void
qs_subst_query(Query *q, QsSubst *s)
{
	ListCell   *lc;
	List	   *perminfos = NIL;
	int			rti = 0;

	foreach(lc, q->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		QsMirror   *m;

		rti++;
		if (rte->rtekind == RTE_RELATION)
		{
			m = qs_mirror_lookup(rte->relid);
			if (m == NULL || !m->usable || m->subquery == NULL)
			{
				s->failed = true;
				return;
			}
			rte->rtekind = RTE_SUBQUERY;
			rte->subquery = qs_mirror_subquery(m, q, rti, rte, s->companions);
			/*
			 * The companions follow the heap's columns in the subquery, so they
			 * are named after them here: whatever reads the alias list by
			 * position (EXPLAIN's deparse) then finds every column the join
			 * rewrite refers to. Anything else and the statement stays on the heap.
			 * Without the rewrite the subquery has the heap's columns only
			 * (qs_mirror_subquery).
			 */
			if (m->joins != NIL && s->companions)
			{
				ListCell   *lj;

				if (rte->eref == NULL || list_length(rte->eref->colnames) != m->natts)
				{
					s->failed = true;
					return;
				}
				foreach(lj, m->joins)
					rte->eref->colnames = lappend(rte->eref->colnames,
												  makeString(pstrdup(((QsJoinExp *) lfirst(lj))->companion)));
			}
			rte->security_barrier = false;
			rte->relid = InvalidOid;
			rte->relkind = 0;
			rte->rellockmode = 0;
			rte->perminfoindex = 0;
			rte->inh = false;
			rte->tablesample = NULL;
			rte->lateral = false;
			{
				Oid			blocked = qs_lock_query(rte->subquery);

				if (OidIsValid(blocked))
				{
					/* not waited for: the statement is the heap's, and nothing is remembered about the mirror */
					s->blocked = blocked;
					return;
				}
			}
			continue;
		}
		if (rte->perminfoindex > 0)
		{
			/*
			 * No permission entry is kept. The heap statement's privileges were
			 * checked for the calling role before this (qs_decide, on the heap
			 * plan); the mirror statement runs as the mirror role, and a check
			 * here would be made as that role (a view's SELECT, say, is the
			 * invoker's). PostgreSQL asserts that a kept entry requires something,
			 * so the entry is dropped rather than emptied.
			 */
			rte->perminfoindex = 0;
		}
	}
	q->rteperminfos = perminfos;
	query_tree_walker(q, qs_subst_walker, s, 0);
}

static bool
qs_subst_walker(Node *node, void *context)
{
	QsSubst    *s = (QsSubst *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		qs_subst_query((Query *) node, s);
		return false;
	}
	return expression_tree_walker(node, qs_subst_walker, context);
}

/* A custom plan is planned for these parameter values and no others. */
static Node *
qs_param_mutator(Node *node, void *context)
{
	QsSubst    *s = (QsSubst *) context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Param))
	{
		Param	   *p = (Param *) node;

		if (p->paramkind == PARAM_EXTERN)
		{
			ParamExternData *prm;
			int16		typlen;
			bool		typbyval;

			if (s->params == NULL || s->params->paramFetch != NULL ||
				p->paramid <= 0 || p->paramid > s->params->numParams)
			{
				s->failed = true;
				return node;
			}
			prm = &s->params->params[p->paramid - 1];
			if (!(prm->pflags & PARAM_FLAG_CONST) || prm->ptype != p->paramtype)
			{
				s->failed = true;
				return node;
			}
			get_typlenbyval(p->paramtype, &typlen, &typbyval);
			return (Node *) makeConst(p->paramtype, p->paramtypmod, p->paramcollid, (int) typlen,
									  prm->isnull ? (Datum) 0 : datumCopy(prm->value, typbyval, typlen),
									  prm->isnull, typbyval);
		}
		return node;
	}
	if (IsA(node, Query))
		return (Node *) query_tree_mutator((Query *) node, qs_param_mutator, context, 0);
	return expression_tree_mutator(node, qs_param_mutator, context);
}

/* ---------------------------------------------------------------- the routed plan */

typedef enum
{
	QCONV_COPY,
	QCONV_NUMERIC_INT8,
	QCONV_PAD_CHAR,				/* char(n): the engine's trimmed text, padded back to n on the way out */
	QCONV_MIRROR_TYPE,			/* allow_unsafe: the mirror's own type; no heap fallback */
} QsConv;

static CustomScanMethods qs_scan_methods;
static CustomExecMethods qs_exec_methods;

typedef struct QsScanState
{
	CustomScanState css;
	int			join_keys;		/* join keys rewritten to companions in the mirror statement */
	int			zone_flags;		/* QS_ZONE_*: the statement depends on the session TimeZone */
	char	   *fold_zone;		/* the TimeZone a folded time value was made in ("": none; qs_fold_check) */
	char	   *fold_xact;		/* the transaction a folded now() was read in ("": none) */
	PlanState  *mirror_ps;
	PlanState  *heap_ps;
	Plan	   *mirror_plan;
	Plan	   *heap_plan;
	int			eflags;
	int			side;			/* 0 not started, 1 mirror, 2 heap */
	int			natts;
	AttrNumber *heap_attno;
	int		   *conv;
	uint64		queryid;
	char	   *reason;
	char	   *fallback;
	bool		can_fallback;
	Tuplestorestate *buf;		/* the mirror's rows, held back until it is known to finish */
	TupleTableSlot *buf_slot;
	bool		mirror_failed;	/* the mirror raised an error (as opposed to not being asked) */
	int			heap_reason;
	bool		buf_done;		/* the buffer has been handed out */
	bool		mirror_done;	/* the mirror returned its last row */
	bool		explain_only;	/* EXPLAIN without ANALYZE: the mirror node only describes itself */
	bool		eager;			/* in a transaction block: the mirror's whole answer is taken at start */
	bool		streamed;		/* rows were passed on while the mirror was still running */
	bool		timing;
	uint64		mirror_rows;
	instr_time	mirror_time;
	double		waited_ms;
	char	   *mirror_plan_text;
	List	   *join_seen;		/* QsJoinSeen: the columns this scan compares, checked when it began */
	uint64		join_gen;		/* qs_shared->join_gen when join_seen was last verified */
	List	   *fold_params;	/* the unfolded expressions of the mirror's parameters (qs_fold_bind) */
	ParamListInfo fold_pl;		/* their values, as this transaction sees them; NULL if there are none */
} QsScanState;
static bool qs_fold_bind(QsScanState *st, EState *estate, char *why, size_t whylen);

static bool
qs_is_duckdb_scan(Plan *plan)
{
	return plan && IsA(plan, CustomScan) && ((CustomScan *) plan)->methods &&
		strcmp(((CustomScan *) plan)->methods->CustomName, QS_DUCKDB_SCAN_NAME) == 0;
}

static bool
qs_offset_walker(Node *node, void *context)
{
	int			offset = *(int *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varno > 0 && !IS_SPECIAL_VARNO(v->varno))
			v->varno += offset;
		if (v->varnosyn > 0)
			v->varnosyn += offset;
		return false;
	}
	return expression_tree_walker(node, qs_offset_walker, context);
}

/*
 * Wrap pg_duckdb's plan and the heap plan in one node. The heap statement's
 * range table and permission entries stay in the result, so the executor
 * checks the heap table's privileges exactly as it would have, and the plan
 * depends on the heap relations for invalidation.
 */
static PlannedStmt *
qs_combine(PlannedStmt *heap, PlannedStmt *mirror, uint64 queryid, const char *reason,
		   bool lenient, char *why, size_t whylen, List *mirror_relids, List *heap_relids)
{
	CustomScan *ms = (CustomScan *) mirror->planTree;
	CustomScan *cs;
	List	   *heap_out = NIL;
	List	   *tlist = NIL,
			   *scan_tlist = NIL,
			   *attnos = NIL,
			   *convs = NIL,
			   *colnames = NIL;
	ListCell   *lh,
			   *lm;
	int			rtoffset = list_length(heap->rtable);
	int			permoffset = list_length(heap->permInfos);
	RangeTblEntry *dummy;
	int			dummy_rti;
	int			i;

	if (ms->scan.scanrelid != 0 || ms->scan.plan.lefttree || ms->scan.plan.righttree ||
		ms->custom_plans != NIL || ms->scan.plan.initPlan != NIL || mirror->subplans != NIL ||
		mirror->paramExecTypes != NIL || mirror->rowMarks != NIL || mirror->resultRelations != NIL)
	{
		snprintf(why, whylen, "pg_duckdb's plan has a shape this version does not know");
		return NULL;
	}
	i = 0;
	foreach(lh, heap->planTree->targetlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lh);

		i++;
		if (!tle->resjunk)
		{
			heap_out = lappend(heap_out, tle);
			attnos = lappend_int(attnos, i);
		}
	}
	foreach(lm, ms->scan.plan.targetlist)
		if (lfirst_node(TargetEntry, lm)->resjunk)
		{
			snprintf(why, whylen, "pg_duckdb's plan has hidden columns");
			return NULL;
		}
	if (list_length(heap_out) != list_length(ms->scan.plan.targetlist))
	{
		snprintf(why, whylen, "the mirror returns %d columns, the heap %d",
				 list_length(ms->scan.plan.targetlist), list_length(heap_out));
		return NULL;
	}

	/* the row-naming entry goes right after the mirror statement's own */
	dummy_rti = rtoffset + list_length(mirror->rtable) + 1;
	i = 0;
	forboth(lh, heap_out, lm, ms->scan.plan.targetlist)
	{
		TargetEntry *h = lfirst_node(TargetEntry, lh);
		TargetEntry *m = lfirst_node(TargetEntry, lm);
		Oid			ht = exprType((Node *) h->expr),
					mt = exprType((Node *) m->expr);
		int32		hm = exprTypmod((Node *) h->expr),
					mm = exprTypmod((Node *) m->expr);
		Oid			hc = exprCollation((Node *) h->expr);
		int			conv = QCONV_COPY;
		Oid			outt = ht;
		int32		outm = hm;

		i++;
		if (ht == mt && (hm == mm || ht == NUMERICOID))
		{
			/*
			 * A numeric is the same datum whatever precision the column
			 * descriptor claims; the heap's descriptor is the one the client
			 * sees.
			 */
		}
		else if (ht == INT8OID && mt == NUMERICOID)
			conv = QCONV_NUMERIC_INT8;
		else if (ht == BPCHAROID && mt == TEXTOID && hm >= 0)
			/* the engine's trimmed value; the heap's column is padded to hm - VARHDRSZ */
			conv = QCONV_PAD_CHAR;
		else if (ht == VARCHAROID && mt == TEXTOID)
			/* the same bytes: a varchar is text without a length check the heap already made */
			conv = QCONV_COPY;
		else if (lenient)
		{
			conv = QCONV_MIRROR_TYPE;
			outt = mt;
			outm = mm;
			hc = exprCollation((Node *) m->expr);
		}
		else
		{
			snprintf(why, whylen, "column %d: heap %s, mirror %s", i,
					 format_type_with_typemod(ht, hm), format_type_with_typemod(mt, mm));
			return NULL;
		}
		convs = lappend_int(convs, conv);
		colnames = lappend(colnames, makeString(pstrdup(h->resname ? h->resname : "?column?")));
		scan_tlist = lappend(scan_tlist,
							 makeTargetEntry((Expr *) makeVar(dummy_rti, i, outt, outm, hc, 0), i,
											 h->resname ? pstrdup(h->resname) : NULL, false));
		tlist = lappend(tlist,
						makeTargetEntry((Expr *) makeVar(INDEX_VAR, i, outt, outm, hc, 0), i,
										h->resname ? pstrdup(h->resname) : NULL, false));
		((TargetEntry *) llast(tlist))->resorigtbl = h->resorigtbl;
		((TargetEntry *) llast(tlist))->resorigcol = h->resorigcol;
	}

	/* the mirror statement's range table goes after the heap's */
	foreach(lm, mirror->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lm);

		if (rte->perminfoindex > 0)
			rte->perminfoindex += permoffset;
	}
	qs_offset_walker((Node *) ms->custom_scan_tlist, &rtoffset);
	qs_offset_walker((Node *) ms->custom_exprs, &rtoffset);
	if (ms->custom_relids)
	{
		Bitmapset  *shifted = NULL;
		int			x = -1;

		while ((x = bms_next_member(ms->custom_relids, x)) >= 0)
			shifted = bms_add_member(shifted, x + rtoffset);
		ms->custom_relids = shifted;
	}
	heap->rtable = list_concat(heap->rtable, mirror->rtable);
	/* a name for each output column, for EXPLAIN VERBOSE */
	dummy = makeNode(RangeTblEntry);
	dummy->rtekind = RTE_RESULT;
	dummy->eref = makeAlias("quicksilver", colnames);
	dummy->alias = makeAlias("quicksilver", NIL);
	dummy->lateral = false;
	dummy->inFromCl = false;
	heap->rtable = lappend(heap->rtable, dummy);
	Assert(list_length(heap->rtable) == dummy_rti);

	heap->permInfos = list_concat(heap->permInfos, mirror->permInfos);
	heap->relationOids = list_concat_unique_oid(heap->relationOids, mirror->relationOids);

	/*
	 * A plan may be kept (a prepared statement without parameters is planned
	 * once). It must then die with anything the decision rested on: the
	 * mirror relations, the registry, the allowlist. The plan cache discards
	 * a plan when a relation in relationOids changes, and the triggers on the
	 * two tables send exactly that signal. And whoever runs the plan must
	 * hold a lock on the mirror relations, as it does on the heap's: an
	 * entry in the range table is what the plan cache locks before reuse.
	 */
	heap->relationOids = list_concat_unique_oid(heap->relationOids, mirror_relids);
	heap->relationOids = list_append_unique_oid(heap->relationOids, qs_mirrors_relid);
	heap->relationOids = list_append_unique_oid(heap->relationOids, qs_allowlist_relid);
	heap->relationOids = qs_append_valid(heap->relationOids, qs_allowover_relid);
	heap->relationOids = qs_append_valid(heap->relationOids, qs_deleted_relid);
	/*
	 * No range table entry is added for a mirror relation: the plan cache locks every range table entry
	 * that names a relation before it reuses a plan, and a lock it waits for while the heap is held is one
	 * side of a cycle with a standby's replay (docs/40, "Lock order"). The mirror views are dependencies for
	 * invalidation (relationOids, above); their statements carry no view OID (qs_build_mirror_body).
	 */
	heap->invalItems = list_concat(heap->invalItems, mirror->invalItems);
	heap->dependsOnRole = heap->dependsOnRole || mirror->dependsOnRole;

	cs = makeNode(CustomScan);
	cs->scan.plan.startup_cost = heap->planTree->startup_cost;
	cs->scan.plan.total_cost = heap->planTree->total_cost;	/* the only cost PostgreSQL knows */
	cs->scan.plan.plan_rows = heap->planTree->plan_rows;
	cs->scan.plan.plan_width = heap->planTree->plan_width;
	cs->scan.plan.parallel_aware = false;
	cs->scan.plan.parallel_safe = false;
	cs->scan.plan.targetlist = tlist;
	cs->scan.scanrelid = 0;
	cs->flags = 0;
	cs->custom_plans = list_make2(ms, heap->planTree);
	cs->custom_scan_tlist = scan_tlist;
	cs->custom_private = list_make5(attnos, convs, makeString(pstrdup(reason)),
									makeString(psprintf(UINT64_FORMAT, queryid)), heap_relids);
	/* sixth: the join keys rewritten to companions (EXPLAIN) */
	cs->custom_private = lappend(cs->custom_private, makeInteger(qs_join_keys_now));
	/* seventh: each join column the rewrites compare, as (heap oid, column name) */
	cs->custom_private = lappend(cs->custom_private, qs_join_used_now);
	/* eighth: what the statement depends on in the session TimeZone (QS_ZONE_*) */
	cs->custom_private = lappend(cs->custom_private, makeInteger(qs_zone_flags_now));
	/* ninth and tenth: the TimeZone and the transaction a folded time value was made in ("" if none; qs_fold_check) */
	cs->custom_private = lappend(cs->custom_private, makeString(qs_fold_zone_now ? pstrdup(qs_fold_zone_now) : pstrdup("")));
	cs->custom_private = lappend(cs->custom_private, makeString(qs_fold_xact_now ? pstrdup(qs_fold_xact_now) : pstrdup("")));
	/* eleventh: the unfolded expressions the mirror's parameters are evaluated from (qs_fold_bind) */
	cs->custom_private = lappend(cs->custom_private, copyObject(qs_fold_used_now));
	cs->methods = &qs_scan_methods;

	heap->planTree = (Plan *) cs;
	heap->parallelModeNeeded = false;
	return heap;
}

static Node *
qs_create_scan_state(CustomScan *cscan)
{
	QsScanState *st = (QsScanState *) newNode(sizeof(QsScanState), T_CustomScanState);

	st->css.methods = &qs_exec_methods;
	return (Node *) st;
}

/*
 * A statement that pg_duckdb was executing when it was cancelled comes back as
 * XX000 "Query cancelled" (its own interrupt error), not as 57014. When the
 * cancel was a statement_timeout, or a cancel request from the client, that is
 * the same event PostgreSQL reports as 57014 on the heap, so the error is
 * translated to it. Any other cause (a shutdown, a cancel PostgreSQL did not
 * ask for) is left as it is.
 */
static bool
qs_translate_cancel(ErrorData *ed)
{
	if (ed->elevel != ERROR || ed->message == NULL || ed->sqlerrcode != ERRCODE_INTERNAL_ERROR)
		return false;
	if (strstr(ed->message, "Query cancelled") == NULL && strstr(ed->message, "INTERRUPT Error") == NULL)
		return false;
	if (ProcDiePending)
		return false;
	if (get_timeout_indicator(STATEMENT_TIMEOUT, false))
		ed->message = "canceling statement due to statement timeout";
	else if (QueryCancelPending)
		ed->message = "canceling statement due to user request";
	else
		return false;
	ed->sqlerrcode = ERRCODE_QUERY_CANCELED;
	ed->detail = NULL;
	ed->detail_log = NULL;
	ed->hint = NULL;
	ed->context = NULL;
	return true;
}

/*
 * Rethrow an error caught on the mirror path (in a PG_CATCH, with `ed` its
 * copy): as it was, or translated by qs_translate_cancel.
 */
static void
qs_rethrow(ErrorData *ed)
{
	if (!qs_translate_cancel(ed))
		PG_RE_THROW();
	ThrowErrorData(ed);
}

/* Errors that mean "stop", not "this side cannot answer". */
static bool
qs_must_rethrow(int sqlerrcode)
{
	return sqlerrcode == ERRCODE_QUERY_CANCELED ||
		sqlerrcode == ERRCODE_STATEMENT_TOO_COMPLEX ||
		sqlerrcode == ERRCODE_INSUFFICIENT_PRIVILEGE ||
		ERRCODE_TO_CATEGORY(sqlerrcode) == ERRCODE_TRANSACTION_ROLLBACK ||	/* 40: deadlock, serialization */
		ERRCODE_TO_CATEGORY(sqlerrcode) == ERRCODE_INSUFFICIENT_RESOURCES ||	/* 53: out of memory, disk full */
		ERRCODE_TO_CATEGORY(sqlerrcode) == ERRCODE_OPERATOR_INTERVENTION;	/* 57: cancel, shutdown */
}

/*
 * May an error thrown while the mirror was being planned or run be answered
 * from the heap instead?
 *
 * There is no subtransaction around the mirror (pg_duckdb refuses to start
 * one once its DuckDB transaction is open), so nothing rolls back what the
 * failing code had acquired. The only errors swallowed are therefore the ones
 * where there is nothing to roll back: an error DuckDB raised, which pg_duckdb
 * turns into a PostgreSQL error at its own C++ boundary, after the C++ stack
 * has unwound and released what it held, and which it prefixes with the name
 * of the entry point. DuckDB reads the lake's files; it takes no buffer pin,
 * no relcache reference and no lightweight lock on the way. Anything else is
 * rethrown: an error of PostgreSQL's own (it may have been holding any of
 * those), anything that is not a plain ERROR, a cancel or a shutdown however
 * it is spelled, and the classes a retry on the heap must not hide.
 */
static bool
qs_mirror_error_ok(ErrorData *ed)
{
	if (ed->elevel != ERROR || QueryCancelPending || ProcDiePending)
		return false;
	if (qs_must_rethrow(ed->sqlerrcode))
		return false;
	if (ed->message == NULL)
		return false;
	/* pg_duckdb's refusal at the door (after an EXPLAIN in the same transaction): nothing has been started */
	if (strcmp(ed->message, "DuckDB execution is not supported inside functions") == 0)
		return true;
	if (strncmp(ed->message, "(PGDuckDB/", 10) != 0)
		return false;
	if (strstr(ed->message, "INTERRUPT Error") || strstr(ed->message, "Query cancelled") ||
		strstr(ed->message, "FATAL Error"))
		return false;
	/*
	 * DuckDB ran out of memory (a session's duckdb.max_memory, or the lake's
	 * working set) or hit one of its own internal errors. Every caller of this
	 * is before the first row of the statement has been returned, so the heap
	 * can answer it as it answers any other mirror failure: the statement needs
	 * no more than the heap does. The class is logged once per backend, so that
	 * a mirror that keeps failing this way is visible without a line per query.
	 */
	if (strstr(ed->message, "Out of Memory Error") || strstr(ed->message, "INTERNAL Error"))
	{
		static bool warned = false;

		if (!warned)
		{
			const char *cls = strstr(ed->message, "Out of Memory Error") ? "Out of Memory Error" : "INTERNAL Error";

			warned = true;
			ereport(WARNING,
					(errmsg("quicksilver answered from the heap: the mirror failed with DuckDB \"%s\"", cls),
					 errdetail("This is logged once per backend. The statement itself was answered correctly.")));
		}
	}
	return true;
}

static void
qs_to_heap(QsScanState *st, QsReason reason, const char *msg)
{
	char	   *line = MemoryContextStrdup(st->css.ss.ps.state->es_query_cxt, msg);

	/* DuckDB's messages go on for lines; the first one says what happened */
	if (strchr(line, '\n'))
		*strchr(line, '\n') = '\0';
	msg = line;
	st->side = 2;
	st->heap_reason = reason;
	qs_in_begin = true;
	st->fallback = line;
	st->buf_done = true;
	if (!IsTransactionBlock() && st->mirror_failed)
		qs_cache_negative(st->queryid, QR_MIRROR_PLAN_FAILED, msg, qs_negative_ttl);
	qs_record(st->queryid, false, reason, msg, NIL, 0, 0);
	qs_in_begin = false;
}

/* One row of the mirror's, as the heap would have typed it. */
static void
qs_convert(QsScanState *st, TupleTableSlot *child, TupleTableSlot *slot, bool from_mirror)
{
	int			i;

	ExecClearTuple(slot);
	slot_getallattrs(child);
	for (i = 0; i < st->natts; i++)
	{
		int			src = from_mirror ? i : st->heap_attno[i] - 1;

		slot->tts_isnull[i] = child->tts_isnull[src];
		slot->tts_values[i] = child->tts_values[src];
		if (from_mirror && st->conv[i] == QCONV_NUMERIC_INT8 && !slot->tts_isnull[i])
			slot->tts_values[i] = DirectFunctionCall1(numeric_int8, slot->tts_values[i]);
		if (from_mirror && st->conv[i] == QCONV_PAD_CHAR && !slot->tts_isnull[i])
			slot->tts_values[i] = DirectFunctionCall3(bpcharin,
													  CStringGetDatum(TextDatumGetCString(slot->tts_values[i])),
													  ObjectIdGetDatum(InvalidOid),
													  Int32GetDatum(TupleDescAttr(slot->tts_tupleDescriptor, i)->atttypmod));
	}
	ExecStoreVirtualTuple(slot);
}

/*
 * Every call into pg_duckdb's node is made as the mirror role, unless the
 * caller is a superuser (see QsElev), and, under EXPLAIN ANALYZE, with the portal's command tag turned
 * into SELECT: pg_duckdb looks at that tag to decide whether to run the
 * statement or DuckDB's own EXPLAIN ANALYZE of it, which returns no rows and
 * runs it a second time to be described. An explained statement is run the
 * way it would have been run, once, and its rows are counted here.
 */
typedef struct QsCall
{
	QsElev		elev;
	bool		swapped;
} QsCall;

static inline void
qs_call_begin(QsScanState *st, QsCall *c)
{
	c->swapped = !st->explain_only && ActivePortal != NULL && ActivePortal->commandTag == CMDTAG_EXPLAIN;
	if (c->swapped)
		ActivePortal->commandTag = CMDTAG_SELECT;
	qs_elev_begin(&c->elev);
}

static inline void
qs_call_end(QsCall *c)
{
	qs_elev_end(&c->elev);
	if (c->swapped && ActivePortal != NULL)
		ActivePortal->commandTag = CMDTAG_EXPLAIN;
}

/*
 * The mirror has said everything, or is not wanted any more: end its node,
 * and DuckDB's transaction with it. False if DuckDB did not finish the
 * statement (qs_duck_end), which matters to a caller that took "no more rows"
 * for the end of the answer.
 */
static bool
qs_mirror_finish(QsScanState *st)
{
	if (st->mirror_ps)
	{
		QsCall		call;

		qs_call_begin(st, &call);
		ExecEndNode(st->mirror_ps);
		qs_call_end(&call);
		st->mirror_ps = NULL;
		if (qs_mirror_live > 0)
			qs_mirror_live--;
	}
	return qs_duck_end(false);
}

/* The mirror raised an error DuckDB made: forget its node and let the heap answer. */
static void
qs_mirror_failed(QsScanState *st, const char *message)
{
	if (st->buf)
		tuplestore_end(st->buf);
	st->buf = NULL;
	st->mirror_failed = true;
	st->mirror_done = false;
	st->mirror_rows = 0;

	/*
	 * The node threw: it is not ended (ExecEndNode on it would run
	 * pg_duckdb's end-of-scan on a state its own error path has already
	 * cleaned up). What it allocated in PostgreSQL goes with the query's
	 * memory context, as it would on an abort.
	 */
	if (st->mirror_ps && qs_mirror_live > 0)
		qs_mirror_live--;
	st->mirror_ps = NULL;
	(void) qs_duck_end(true);
	qs_to_heap(st, QR_FALLBACK, message);
}

#define QS_CUT_SHORT "the mirror's result ended early: DuckDB failed after it had started returning rows, and pg_duckdb raised no error"

/*
 * Make pg_duckdb open an explicit DuckDB transaction for what follows.
 *
 * It does when it believes the statement is not a top-level one, and it
 * believes that from the moment its planner hook has planned anything for
 * PostgreSQL in this transaction. That is every statement the router has
 * just planned (the heap plan went through that hook), but not a plan kept
 * from an earlier transaction: for that one pg_duckdb would run the mirror's
 * statement in DuckDB's autocommit mode, where a failure leaves nothing
 * behind for qs_duck_end to find. Its hook is given a statement of no
 * consequence to plan. (Sending DuckDB a BEGIN instead is no good: where a
 * transaction is already open it fails, and the failure invalidates it.)
 */
static void
qs_duck_explicit(void)
{
	Query	   *q;

	if (prev_planner_hook == NULL)
		return;
	q = makeNode(Query);
	q->commandType = CMD_SELECT;
	q->querySource = QSRC_ORIGINAL;
	q->canSetTag = true;
	q->targetList = list_make1(makeTargetEntry((Expr *) makeConst(INT4OID, -1, InvalidOid, sizeof(int32),
																   Int32GetDatum(1), false, true),
											   1, pstrdup("one"), false));
	q->jointree = makeFromExpr(NIL, NULL);
	(void) prev_planner_hook(q, "SELECT 1", 0, NULL);
}

static bool
qs_mirror_start(QsScanState *st, EState *estate)
{
	MemoryContext old = CurrentMemoryContext;
	QsCall		call;
	ParamListInfo saved_params;
	instr_time	t0,
				t1;

	INSTR_TIME_SET_CURRENT(t0);

	qs_duck_used = true;
	qs_duck_explicit();
	qs_call_begin(st, &call);
	/*
	 * pg_duckdb's scan takes its parameters from the list in force when it begins (its ExecInitNode):
	 * the mirror's parameters, the folded times, are offered for that one node. The heap's node is
	 * initialised before this, with the statement's own list, and is not touched.
	 */
	saved_params = estate->es_param_list_info;
	if (st->fold_pl != NULL)
		estate->es_param_list_info = st->fold_pl;
	PG_TRY();
	{
		st->mirror_ps = ExecInitNode(st->mirror_plan, estate, st->eflags);
		qs_mirror_live++;
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		estate->es_param_list_info = saved_params;
		qs_call_end(&call);
		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		if (!st->can_fallback || !qs_mirror_error_ok(ed))
			qs_rethrow(ed);
		FlushErrorState();
		st->mirror_ps = NULL;
		qs_lakes_attached = false;
		qs_mirror_failed(st, ed->message);
		return false;
	}
	PG_END_TRY();
	estate->es_param_list_info = saved_params;
	qs_call_end(&call);
	qs_duck_count();
	INSTR_TIME_SET_CURRENT(t1);
	INSTR_TIME_ACCUM_DIFF(st->mirror_time, t1, t0);
	return true;
}

/*
 * Take the mirror's rows and hold them back.
 *
 * Nothing has been returned yet, so nothing has reached the client: if the
 * mirror fails anywhere in this stretch (a value it cannot represent, a file
 * that went away, an overflow PostgreSQL would also report) the heap answers
 * the whole statement and the client never knows.
 *
 * Outside a transaction block the stretch ends when the rows no longer fit
 * in work_mem: the rest is streamed, and an error after that point is the
 * client's to see, as an error, with no retry on the heap behind it (the
 * rows already sent cannot be taken back, and sending the heap's as well
 * would send some twice).
 *
 * In a transaction block (`all`) the mirror is read to its end here, however
 * large the answer (the tuplestore goes to a temporary file past work_mem),
 * and its node and DuckDB's transaction are ended before the first row is
 * returned: the client may send anything next (a SAVEPOINT, a write), with a
 * cursor or a suspended portal still open over these rows, and pg_duckdb must
 * be idle when it does.
 */
static void
qs_mirror_drain(QsScanState *st, bool all)
{
	TupleTableSlot *slot = st->css.ss.ss_ScanTupleSlot;
	MemoryContext old = CurrentMemoryContext;
	QsCall		call;
	instr_time	t0,
				t1;

	INSTR_TIME_SET_CURRENT(t0);
	qs_call_begin(st, &call);
	PG_TRY();
	{
		MemoryContext qcxt = MemoryContextSwitchTo(st->css.ss.ps.state->es_query_cxt);

		st->buf = tuplestore_begin_heap(false, false, work_mem);
		tuplestore_set_eflags(st->buf, st->eflags & EXEC_FLAG_REWIND);
		MemoryContextSwitchTo(qcxt);
		for (;;)
		{
			TupleTableSlot *child = ExecProcNode(st->mirror_ps);

			if (TupIsNull(child))
			{
				st->mirror_done = true;
				break;
			}
			st->mirror_rows++;
			qs_convert(st, child, slot, true);
			tuplestore_puttupleslot(st->buf, slot);
			if (!all && (!st->can_fallback || !tuplestore_in_memory(st->buf)))
				break;
			CHECK_FOR_INTERRUPTS();
		}
		st->side = 1;
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		qs_call_end(&call);
		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		if (!st->can_fallback || !qs_mirror_error_ok(ed))
			qs_rethrow(ed);
		FlushErrorState();
		qs_mirror_failed(st, ed->message);
		INSTR_TIME_SET_CURRENT(t1);
		INSTR_TIME_ACCUM_DIFF(st->mirror_time, t1, t0);
		return;
	}
	PG_END_TRY();
	qs_call_end(&call);
	ExecClearTuple(slot);

	/*
	 * "No more rows" is the end of the answer only if DuckDB agrees. Nothing
	 * has been returned yet, so if it does not, the heap answers.
	 */
	if (st->mirror_done && !qs_mirror_finish(st))
	{
		if (!st->can_fallback)
			ereport(ERROR,
					(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
					 errmsg("%s", QS_CUT_SHORT)));
		qs_mirror_failed(st, QS_CUT_SHORT);
	}
	INSTR_TIME_SET_CURRENT(t1);
	INSTR_TIME_ACCUM_DIFF(st->mirror_time, t1, t0);
}

static void
qs_begin_scan(CustomScanState *node, EState *estate, int eflags)
{
	QsScanState *st = (QsScanState *) node;
	CustomScan *cs = (CustomScan *) node->ss.ps.plan;
	List	   *attnos = (List *) linitial(cs->custom_private);
	List	   *convs = (List *) lsecond(cs->custom_private);
	ListCell   *la,
			   *lc;
	int			i = 0;

	st->can_fallback = qs_fallback;
	st->mirror_plan = (Plan *) linitial(cs->custom_plans);
	st->heap_plan = (Plan *) lsecond(cs->custom_plans);
	st->eflags = eflags;
	st->explain_only = (eflags & EXEC_FLAG_EXPLAIN_ONLY) != 0;
	st->timing = estate->es_instrument != 0;
	INSTR_TIME_SET_ZERO(st->mirror_time);
	st->natts = list_length(attnos);
	st->heap_attno = palloc(sizeof(AttrNumber) * Max(st->natts, 1));
	st->conv = palloc(sizeof(int) * Max(st->natts, 1));
	forboth(la, attnos, lc, convs)
	{
		st->heap_attno[i] = lfirst_int(la);
		st->conv[i] = lfirst_int(lc);
		if (st->conv[i] == QCONV_MIRROR_TYPE)
			st->can_fallback = false;
		i++;
	}
	st->reason = strVal(lthird(cs->custom_private));
	st->join_keys = list_length(cs->custom_private) > 5 ? intVal(list_nth(cs->custom_private, 5)) : 0;
	st->zone_flags = list_length(cs->custom_private) > 7 ? intVal(list_nth(cs->custom_private, 7)) : 0;
	st->queryid = strtou64(strVal(lfourth(cs->custom_private)), NULL, 10);
	st->fold_zone = list_length(cs->custom_private) > 8 ? strVal(list_nth(cs->custom_private, 8)) : "";
	st->fold_xact = list_length(cs->custom_private) > 9 ? strVal(list_nth(cs->custom_private, 9)) : "";
	st->fold_params = list_length(cs->custom_private) > 10 ? (List *) list_nth(cs->custom_private, 10) : NIL;
	st->fold_pl = NULL;
	st->side = 0;

	/* the heap side is initialised first: it is the one that must always work */
	st->heap_ps = ExecInitNode(st->heap_plan, estate, eflags);
	/* the mirror's node is never shown to EXPLAIN as a child: see qs_explain_scan */
	node->custom_ps = list_make1(st->heap_ps);
	st->buf_slot = MakeSingleTupleTableSlot(node->ss.ss_ScanTupleSlot->tts_tupleDescriptor, &TTSOpsMinimalTuple);

	/*
	 * The plan may be older than this execution. What can have changed
	 * without the plan being thrown away is the session (its role, a
	 * transaction block, a savepoint, the routing mode) and the mirror's
	 * freshness.
	 */
	{
		const char *why = NULL;
		char		stale[QS_DETAIL_LEN];
		bool		join_failed = false;
		int			state = qs_state_blocks(&why);

		if (state >= 0 && why == NULL)
			why = "";
		if (state < 0 && qs_route != QS_ROUTE_AUTO && qs_route != QS_ROUTE_MIRROR)
		{
			state = QR_MODE_HEAP;
			why = "quicksilver.route no longer asks for the mirror";
		}
		if (why == NULL && !qs_mirror_allowed(stale, sizeof(stale)))
		{
			state = QR_UNCONFINED;
			why = stale;
		}
		if (why == NULL)
		{
			/*
			 * Freshness. A plan made a moment ago in this transaction was
			 * checked when it was made, before DuckDB was asked anything
			 * about it. Any other plan (kept from an earlier transaction, or
			 * run a second time in this one) is checked now, against the
			 * position this execution can see: with a wait if the lake has
			 * not been touched in this transaction, and from what was pinned
			 * if it has.
			 */
			/*
			 * Skipped only for the plan the gate was decided for, by the same client
			 * statement of the same transaction. The position it was checked against
			 * was read when that statement was planned, and an answer as of any
			 * instant inside a statement is a correct one, so the replay moving in
			 * between does not matter. The statement's start time is part of the
			 * test so that a plan decided by a statement that then failed (caught by
			 * a savepoint) cannot lend its check to a later statement whose plan
			 * happens to sit at the same address. What is left: two plans at one
			 * address inside one client statement (a function that catches an error
			 * between planning and starting a routed statement, then plans another).
			 */
			bool		gated = qs_gated_plan == (void *) cs && qs_gated_lxid == MyProc->vxid.lxid &&
				qs_gated_stmt == GetCurrentStatementStartTimestamp();

			qs_gated_plan = NULL;
			if (!gated)
			{
				/* no wait here: the executor's start holds the portal's snapshot, as it always did */
				state = qs_gate((List *) list_nth(cs->custom_private, 4), qs_current_lsn(), true, false,
								cs->scan.plan.total_cost, stale, sizeof(stale));
				if (state >= 0)
					why = stale;
				st->waited_ms = qs_waited_ms;
			}
			else
				st->waited_ms = qs_gated_waited_ms;
		}
		/*
		 * The join rewrites compare companions, so each column they use must be complete on
		 * this node now: the plan was made from the report of an earlier moment. A column
		 * that is not answers from the heap, and it is never read from the mirror.
		 */
		if (why == NULL && list_length(cs->custom_private) > 6)
		{
			ListCell   *lj;
			uint64		gen = qs_shared ? pg_atomic_read_u64(&qs_shared->join_gen) : 0;

			foreach(lj, (List *) list_nth(cs->custom_private, 6))
			{
				List	   *pair = (List *) lfirst(lj);
				QsJoinSeen *j = palloc0(sizeof(QsJoinSeen));

				j->relid = (Oid) intVal(linitial(pair));
				strlcpy(j->column, strVal(lsecond(pair)), sizeof(j->column));
				if (!qs_join_complete_now(j->relid, j->column, &j->epoch))
				{
					strlcpy(stale, "a join domain column is not complete on this node", sizeof(stale));
					why = stale;
					state = QR_JOIN_INCOMPLETE;
					join_failed = true;
					st->join_seen = NIL;
					break;
				}
				st->join_seen = lappend(st->join_seen, j);
			}
			st->join_gen = gen;
		}
		if (why)
		{
			if (!st->can_fallback && !qs_fallback && !join_failed)
				why = NULL;		/* the user asked for the mirror's errors, not the heap */
			else if (!st->can_fallback)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("a plan made with quicksilver.allow_unsafe cannot be answered from the heap"),
						 errdetail("%s", why)));
		}
		if (why)
		{
			qs_to_heap(st, state, why);
			return;
		}
	}
	qs_pin();
	if (qs_attach_lakes(false) < 0)
	{
		/* the lake is not readable here now: the heap answers, and the detail says why */
		if (!st->can_fallback)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("a plan made with quicksilver.allow_unsafe cannot be answered from the heap"),
					 errdetail("%s", qs_attach_problem)));
		qs_to_heap(st, QR_LAKE_NOT_ATTACHED, qs_attach_problem);
		return;
	}
	if (st->fold_zone[0] != '\0' || st->fold_xact[0] != '\0')
	{
		char		fwhy[QS_DETAIL_LEN];

		/*
		 * A time value was folded at plan time (qs_fold_query). A plan that is kept runs in later
		 * transactions and sessions; then the heap computes the value, as it would have.
		 */
		if (!qs_fold_check(st->fold_zone, st->fold_xact, fwhy, sizeof(fwhy)))
		{
			if (!st->can_fallback)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("a plan made with quicksilver.allow_unsafe cannot be answered from the heap"),
						 errdetail("%s", fwhy)));
			qs_to_heap(st, QR_FOLDED_TIME, fwhy);
			return;
		}
	}
	if (st->zone_flags != 0)
	{
		char		zwhy[QS_DETAIL_LEN];

		/*
		 * Decided at plan time, and the plan may be older than this session's
		 * TimeZone (a prepared statement planned under another zone): the zone
		 * is checked again now, and DuckDB's own setting is read back.
		 */
		if (!qs_zone_check(st->zone_flags, zwhy, sizeof(zwhy)))
		{
			if (!st->can_fallback)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("a plan made with quicksilver.allow_unsafe cannot be answered from the heap"),
						 errdetail("%s", zwhy)));
			qs_to_heap(st, QR_TIMEZONE, zwhy);
			return;
		}
	}
	if (st->fold_params != NIL)
	{
		char		fwhy[QS_DETAIL_LEN];

		/*
		 * The values of the folded times, as this transaction and this TimeZone give them (the mirror's
		 * parameters). The zone proofs above have been checked for the statement; the time values need
		 * no proof of their own, since PostgreSQL computes them again.
		 */
		if (!qs_fold_bind(st, estate, fwhy, sizeof(fwhy)))
		{
			if (!st->can_fallback)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("a plan made with quicksilver.allow_unsafe cannot be answered from the heap"),
						 errdetail("%s", fwhy)));
			qs_to_heap(st, QR_FOLDED_TIME, fwhy);
			return;
		}
	}
	st->eager = !st->explain_only && qs_in_block();
	if (!qs_mirror_start(st, estate))
		return;
	if (st->eager)
		qs_mirror_drain(st, true);
}

static TupleTableSlot *qs_exec_scan_rows(CustomScanState *node);

/* Every row, and the end of the rows, is checked against the join reports (qs_join_recheck). */
static TupleTableSlot *
qs_exec_scan(CustomScanState *node)
{
	QsScanState *st = (QsScanState *) node;
	TupleTableSlot *slot = qs_exec_scan_rows(node);

	if (st->join_seen != NIL)
		qs_join_recheck(st->join_seen, &st->join_gen);
	return slot;
}

static TupleTableSlot *
qs_exec_scan_rows(CustomScanState *node)
{
	QsScanState *st = (QsScanState *) node;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	TupleTableSlot *child;
	QsCall		call;
	instr_time	t0,
				t1;

	CHECK_FOR_INTERRUPTS();
	if (st->side == 0)
		qs_mirror_drain(st, false);

	if (st->side == 2)
	{
		child = ExecProcNode(st->heap_ps);
		if (TupIsNull(child))
			return ExecClearTuple(slot);
		qs_convert(st, child, slot, false);
		return slot;
	}
	if (!st->buf_done)
	{
		if (tuplestore_gettupleslot(st->buf, true, false, st->buf_slot))
			return st->buf_slot;
		st->buf_done = true;
	}
	if (st->mirror_done)
		return ExecClearTuple(slot);

	/*
	 * Streaming: rows have left the server. An error from here on is not
	 * caught (there is no PG_TRY around this call): it ends the statement as
	 * an error, after the rows already sent and with nothing after them.
	 */
	st->streamed = true;
	if (st->timing)
		INSTR_TIME_SET_CURRENT(t0);
	qs_call_begin(st, &call);
	child = ExecProcNode(st->mirror_ps);
	qs_call_end(&call);
	if (st->timing)
	{
		INSTR_TIME_SET_CURRENT(t1);
		INSTR_TIME_ACCUM_DIFF(st->mirror_time, t1, t0);
	}
	if (TupIsNull(child))
	{
		st->mirror_done = true;

		/*
		 * The stream has ended. If DuckDB did not finish the statement, the
		 * rows the client holds are not the answer, and it must be told.
		 */
		if (!qs_mirror_finish(st))
			ereport(ERROR,
					(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
					 errmsg("the mirror failed after rows had been returned"),
					 errdetail("DuckDB did not finish the statement, and pg_duckdb ended its result without an error. "
							   "The " UINT64_FORMAT " rows already sent are not the whole answer; nothing was sent twice.",
							   st->mirror_rows),
					 errhint("Run the statement again: SET quicksilver.route = heap answers it from the heap.")));
		return ExecClearTuple(slot);
	}
	st->mirror_rows++;
	qs_convert(st, child, slot, true);
	return slot;
}

static void
qs_end_scan(CustomScanState *node)
{
	QsScanState *st = (QsScanState *) node;

	if (st->buf)
		tuplestore_end(st->buf);
	st->buf = NULL;
	if (st->buf_slot)
		ExecDropSingleTupleTableSlot(st->buf_slot);
	st->buf_slot = NULL;
	if (st->mirror_ps)
		(void) qs_mirror_finish(st);
	if (st->heap_ps)
		ExecEndNode(st->heap_ps);
}

static void
qs_rescan(CustomScanState *node)
{
	QsScanState *st = (QsScanState *) node;

	if (st->side == 2)
		ExecReScan(st->heap_ps);
	else if (st->side == 1)
	{
		if (st->mirror_done && st->buf && (st->eflags & EXEC_FLAG_REWIND))
		{
			/* everything the mirror said is still here */
			tuplestore_rescan(st->buf);
			st->buf_done = false;
		}
		else if (st->mirror_ps)
		{
			QsCall		call;

			if (st->buf)
				tuplestore_end(st->buf);
			st->buf = NULL;
			st->buf_done = false;
			st->mirror_done = false;
			st->mirror_rows = 0;
			st->side = 0;
			qs_call_begin(st, &call);
			ExecReScan(st->mirror_ps);
			qs_call_end(&call);
		}
		else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("a statement answered from the mirror cannot be scanned again")));
	}
}

/*
 * DuckDB's plan for the mirror's statement, as pg_duckdb describes it. Only
 * under EXPLAIN without ANALYZE, where the mirror node was prepared as an
 * EXPLAIN and running it describes instead of executes. Asked for once.
 */
static void
qs_explain_mirror_plan(QsScanState *st, List *ancestors, ExplainState *es)
{
	if (st->mirror_plan_text == NULL)
	{
		CustomScanState *child = (CustomScanState *) st->mirror_ps;
		ExplainState *tmp = NewExplainState();
		MemoryContext old = CurrentMemoryContext;
		QsCall		call;
		char	   *text;

		qs_call_begin(st, &call);
		PG_TRY();
		{
			child->methods->ExplainCustomScan(child, ancestors, tmp);
		}
		PG_CATCH();
		{
			ErrorData  *ed;

			qs_call_end(&call);
			MemoryContextSwitchTo(old);
			ed = CopyErrorData();
			if (!qs_mirror_error_ok(ed))
				qs_rethrow(ed);
			FlushErrorState();
			resetStringInfo(tmp->str);
			appendStringInfo(tmp->str, "(not available: %s)", ed->message);
			memset(&call, 0, sizeof(call));
		}
		PG_END_TRY();
		qs_call_end(&call);
		text = tmp->str->data;
		if (strncmp(text, "DuckDB Execution Plan: ", 23) == 0)
			text += 23;
		while (*text == '\n')
			text++;
		while (strlen(text) > 0 && text[strlen(text) - 1] == '\n')
			text[strlen(text) - 1] = '\0';
		st->mirror_plan_text = MemoryContextStrdup(st->css.ss.ps.state->es_query_cxt, text);
	}
	ExplainPropertyText("Mirror Plan", psprintf("\n%s\n", st->mirror_plan_text), es);
}

/*
 * Which side, why, and what the mirror did. pg_duckdb's node is not shown as
 * a child: its own EXPLAIN output is produced by running the statement (again)
 * under DuckDB's EXPLAIN, as whoever is asking, and after a real execution
 * (EXPLAIN ANALYZE, auto_explain) that is an error or worse.
 */
static void
qs_explain_scan(CustomScanState *node, List *ancestors, ExplainState *es)
{
	QsScanState *st = (QsScanState *) node;

	if (!st->fallback)
	{
		ExplainPropertyText("Quicksilver", "mirror", es);
		if (es->costs || es->verbose)
			ExplainPropertyText("Quicksilver Reason", st->reason, es);
		if (st->join_keys > 0)
			ExplainPropertyText("Join keys", psprintf("%d rewritten to companions", st->join_keys), es);
		if (st->explain_only)
		{
			if (st->mirror_ps && (es->costs || es->verbose))
				qs_explain_mirror_plan(st, ancestors, es);
		}
		else if (es->analyze)
		{
			ExplainPropertyUInteger("Mirror Rows", NULL, st->mirror_rows, es);
			ExplainPropertyText("Mirror Result",
								st->eager ? "taken whole at start (transaction block)" :
								st->streamed ? "streamed once past work_mem" : "held back until complete", es);
			if (es->timing)
			{
				ExplainPropertyFloat("Mirror Time", "ms", INSTR_TIME_GET_MILLISEC(st->mirror_time), 3, es);
				if (st->waited_ms > 0)
					ExplainPropertyFloat("Mirror Freshness Wait", "ms", st->waited_ms, 3, es);
			}
		}
	}
	else
	{
		ExplainPropertyText("Quicksilver", psprintf("heap (%s)", qs_reason_names[st->heap_reason]), es);
		if ((es->costs || es->verbose || st->mirror_failed) && st->fallback[0])
			ExplainPropertyText("Quicksilver Detail", st->fallback, es);
	}
}

/* ---------------------------------------------------------------- join keys */

/*
 * The companion a mirror exposes for the heap column attno, if any. A uuid
 * equality is rewritten only when both of its columns have one, in the same
 * domain (quicksilver.join_domains; docs/16).
 */
static QsJoinExp *
qs_join_exposed(QsMirror *m, AttrNumber attno)
{
	ListCell   *lc;

	if (m == NULL || !m->usable)
		return NULL;
	foreach(lc, m->joins)
	{
		QsJoinExp  *je = (QsJoinExp *) lfirst(lc);

		if (je->attno == attno && je->resno > 0)
			return je;
	}
	return NULL;
}

/*
 * One conjunct of a join condition, or of a WHERE clause (an implicit join):
 * "A.x = B.y" with the default uuid equality, both sides plain columns of two
 * different relations of this query that are mirrored. Only AND is looked
 * into; an OR, a NOT, a sublink or a cast is not a conjunct this rewrites.
 */
static void
qs_join_conjunct(Query *q, Node *node, List **out)
{
	ListCell   *lc;
	OpExpr	   *op;
	Var		   *a,
			   *b;
	RangeTblEntry *ra,
			   *rb;
	QsMirror   *ma,
			   *mb;
	QsJoinCand *c;

	if (node == NULL)
		return;
	if (IsA(node, BoolExpr))
	{
		BoolExpr   *be = (BoolExpr *) node;

		if (be->boolop == AND_EXPR)
			foreach(lc, be->args)
				qs_join_conjunct(q, (Node *) lfirst(lc), out);
		return;
	}
	if (!IsA(node, OpExpr))
		return;
	op = (OpExpr *) node;
	if (op->opno != QS_OID_UUIDEQ || list_length(op->args) != 2 ||
		!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
		return;
	a = (Var *) linitial(op->args);
	b = (Var *) lsecond(op->args);
	if (a->varlevelsup != 0 || b->varlevelsup != 0 || a->varattno <= 0 || b->varattno <= 0 ||
		a->vartype != UUIDOID || b->vartype != UUIDOID || a->varno == b->varno)
		return;
	if (a->varno < 1 || a->varno > list_length(q->rtable) || b->varno < 1 || b->varno > list_length(q->rtable))
		return;
	ra = rt_fetch(a->varno, q->rtable);
	rb = rt_fetch(b->varno, q->rtable);
	if (ra->rtekind != RTE_RELATION || rb->rtekind != RTE_RELATION)
		return;
	ma = qs_mirror_lookup(ra->relid);
	mb = qs_mirror_lookup(rb->relid);
	if (ma == NULL || mb == NULL || ma->joins == NIL || mb->joins == NIL)
		return;
	c = palloc0(sizeof(QsJoinCand));
	c->op = op;
	c->rta = a->varno;
	c->atta = a->varattno;
	c->ma = ma;
	c->rtb = b->varno;
	c->attb = b->varattno;
	c->mb = mb;
	*out = lappend(*out, c);
}

/* The join tree of the query's own level: FROM items and the conditions of their joins. */
static void
qs_join_jointree(Query *q, Node *node, List **out)
{
	ListCell   *lc;

	if (node == NULL)
		return;
	if (IsA(node, FromExpr))
	{
		FromExpr   *f = (FromExpr *) node;

		foreach(lc, f->fromlist)
			qs_join_jointree(q, (Node *) lfirst(lc), out);
		qs_join_conjunct(q, f->quals, out);
	}
	else if (IsA(node, JoinExpr))
	{
		JoinExpr   *j = (JoinExpr *) node;

		qs_join_jointree(q, j->larg, out);
		qs_join_jointree(q, j->rarg, out);
		qs_join_conjunct(q, j->quals, out);
	}
}

/*
 * Every query level's own join tree: the top level, and the subqueries in its
 * FROM clause, each with its own range table (a Var is one level's column).
 * Sublinks are not looked into: a semi-join from IN or EXISTS is left alone.
 */
static void
qs_join_query(Query *q, List **out)
{
	ListCell   *lc;

	qs_join_jointree(q, (Node *) q->jointree, out);
	foreach(lc, q->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
			qs_join_query(rte->subquery, out);
	}
}

/*
 * Rewrites the candidates in the substituted statement. Called after
 * qs_subst_query, so the mirror subqueries exist and the candidates' OpExpr
 * nodes are still the ones in that statement. Returns how many were rewritten.
 */
static int
qs_join_apply(List *cands, List **used)
{
	ListCell   *lc;
	int			n = 0;

	/* the comparison the rewrite uses must itself be one the allowlist holds */
	if (!qs_allow_lookup(QA_OPER, QS_OID_INT8EQ, InvalidOid))
		return 0;
	foreach(lc, cands)
	{
		QsJoinCand *c = (QsJoinCand *) lfirst(lc);
		QsJoinExp  *ea = qs_join_exposed(c->ma, c->atta);
		QsJoinExp  *eb = qs_join_exposed(c->mb, c->attb);

		if (ea == NULL || eb == NULL || strcmp(ea->domain, eb->domain) != 0)
			continue;
		/*
		 * Both companions must be complete on this node now: a file that lacks one
		 * reads NULL for it, and a NULL never compares equal. qs_begin_scan checks
		 * this again, when the plan is run, and the scan checks it while it runs.
		 */
		if (!qs_join_complete_now(c->ma->heap, ea->column, NULL) ||
			!qs_join_complete_now(c->mb->heap, eb->column, NULL))
			continue;
		*used = lappend(*used, list_make2(makeInteger((int) c->ma->heap), makeString(pstrdup(ea->column))));
		*used = lappend(*used, list_make2(makeInteger((int) c->mb->heap), makeString(pstrdup(eb->column))));
		c->op->opno = QS_OID_INT8EQ;
		c->op->opfuncid = get_opcode(QS_OID_INT8EQ);
		c->op->args = list_make2(makeVar(c->rta, ea->resno, INT8OID, -1, InvalidOid, 0),
								 makeVar(c->rtb, eb->resno, INT8OID, -1, InvalidOid, 0));
		n++;
	}
	return n;
}

/* ---------------------------------------------------------------- the decision */

typedef struct QsRels
{
	int			mirrored;
	int			other;
	List	   *mirror_oids;
} QsRels;

/* Which relations does the statement read, at any depth? Nothing else. */
static bool
qs_rels_walker(Node *node, void *context)
{
	QsRels	   *r = (QsRels *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		ListCell   *lc;

		foreach(lc, ((Query *) node)->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_RELATION)
			{
				QsMirror   *m = qs_mirror_lookup(rte->relid);

				if (m)
				{
					r->mirrored++;
					r->mirror_oids = list_append_unique_oid(r->mirror_oids, m->mirror);
				}
				else
					r->other++;
			}
		}
		return query_tree_walker((Query *) node, qs_rels_walker, context, 0);
	}
	return expression_tree_walker(node, qs_rels_walker, context);
}

/* ================================================================ folding of time values */

/*
 * A date, timestamp or timestamptz expression whose operands are all constants is evaluated here,
 * by PostgreSQL's own evaluator, and the mirror is given the value as a constant. DuckDB then
 * never computes it, which is what the walk needs: "now() - interval '90 days'" is not an operator
 * the allowlist can prove for a column, but its value is one PostgreSQL gives.
 *
 * Immutable functions and operators give the same value wherever and whenever they run. A stable
 * one is folded only when it is named in qs_fold_proc_names (the time functions, their zone
 * dependent casts and interval arithmetic) or is one of the SQL time functions (CURRENT_TIMESTAMP
 * and the others): its value depends on the session TimeZone, and the transaction start for the
 * ones that read the clock. Those plans are kept with the zone and the transaction they were
 * folded in (qs_fold_stamp), and the routed plan runs only there (qs_fold_check); anywhere else the
 * heap computes the value itself. Nothing else is folded.
 *
 * Only results of type date, timestamp and timestamptz are folded. An error (a value out of range)
 * leaves the expression as it was, and the walk then refuses it, as it refuses any other. A
 * cancellation is not an error to swallow.
 */
#define QS_FOLD_CLOCK	1		/* the value depends on the transaction start (now(), CURRENT_TIMESTAMP ...) */
#define QS_FOLD_ZONE	2		/* the value depends on the session TimeZone */

static const char *const qs_fold_proc_names[] = {
	"now()",
	"transaction_timestamp()",
	"timestamptz(date)",
	"date(timestamp with time zone)",
	"timestamptz(timestamp without time zone)",
	"timestamptz_pl_interval(timestamp with time zone,interval)",
	"timestamptz_mi_interval(timestamp with time zone,interval)",
};
#define QS_FOLD_CLOCK_PROCS	2	/* the first two entries read the transaction start */
static Oid	qs_fold_procs[lengthof(qs_fold_proc_names)];
static bool qs_fold_procs_ready = false;
static int	qs_fold_seen = 0;	/* QS_FOLD_* of the folds made by the current decision */

/* the index of a stable function in qs_fold_proc_names, or -1 */
static int
qs_fold_stable_index(Oid funcid)
{
	size_t		i;

	if (!qs_fold_procs_ready)
	{
		for (i = 0; i < lengthof(qs_fold_proc_names); i++)
			qs_fold_procs[i] = qs_resolve(F_TO_REGPROCEDURE, qs_fold_proc_names[i]);
		qs_fold_procs_ready = true;
	}
	for (i = 0; i < lengthof(qs_fold_proc_names); i++)
		if (OidIsValid(qs_fold_procs[i]) && qs_fold_procs[i] == funcid)
			return (int) i;
	return -1;
}

/* the SQL time functions that are stable (zone and clock); the rest (CURRENT_USER ...) are not folded */
static bool
qs_fold_sqlvalue_ok(SQLValueFunctionOp op)
{
	switch (op)
	{
		case SVFOP_CURRENT_DATE:
		case SVFOP_CURRENT_TIME:
		case SVFOP_CURRENT_TIME_N:
		case SVFOP_CURRENT_TIMESTAMP:
		case SVFOP_CURRENT_TIMESTAMP_N:
		case SVFOP_LOCALTIME:
		case SVFOP_LOCALTIME_N:
		case SVFOP_LOCALTIMESTAMP:
		case SVFOP_LOCALTIMESTAMP_N:
			return true;
		default:
			return false;
	}
}

static bool
qs_all_const(List *args)
{
	ListCell   *lc;

	foreach(lc, args)
		if (!IsA(lfirst(lc), Const))
			return false;
	return true;
}

static bool
qs_fold_type_ok(Oid typid)
{
	return typid == DATEOID || typid == TIMESTAMPOID || typid == TIMESTAMPTZOID;
}

/*
 * A stable fold is marked by its constant's location (the parser never gives a location below -1):
 * QS_FOLD_MARK(i) is the i-th entry of qs_fold_list, the unfolded expression it was made from.
 */
#define QS_FOLD_MARK(i)		(-1000 - (i))
#define QS_FOLD_MARKED(c)	(((Const *) (c))->location <= -1000)
#define QS_FOLD_INDEX(c)	(-1000 - ((Const *) (c))->location)


/* a folded value that is a parameter: not NULL, and finite (DuckDB gets it as a value of its type) */
static bool
qs_fold_param_ok(Const *c)
{
	if (c == NULL || c->constisnull)
		return false;
	if (c->consttype == DATEOID)
		return !DATE_NOT_FINITE(DatumGetDateADT(c->constvalue));
	if (c->consttype == TIMESTAMPOID || c->consttype == TIMESTAMPTZOID)
		return !TIMESTAMP_NOT_FINITE(DatumGetTimestamp(c->constvalue));
	return false;
}

static bool
qs_has_marked(List *args)
{
	ListCell   *lc;

	foreach(lc, args)
		if (IsA(lfirst(lc), Const) && QS_FOLD_MARKED(lfirst(lc)))
			return true;
	return false;
}

/*
 * The walk has been made on the folded tree; the mirror statement is the same tree with each marked
 * constant written as a parameter, numbered in the order it appears. Returns the copy; the unfolded
 * expressions it needs are in qs_fold_used.
 */
typedef struct QsFoldParamCtx
{
	List	   *used;			/* the unfolded expressions, one per parameter */
} QsFoldParamCtx;

static Node *
qs_fold_param_mutator(Node *node, void *context)
{
	QsFoldParamCtx *c = (QsFoldParamCtx *) context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Const) && QS_FOLD_MARKED(node))
	{
		Const	   *k = (Const *) node;
		Param	   *p = makeNode(Param);

		c->used = lappend(c->used, copyObject(list_nth(qs_fold_list, QS_FOLD_INDEX(node))));
		p->paramkind = PARAM_EXTERN;
		p->paramid = list_length(c->used);
		p->paramtype = k->consttype;
		p->paramtypmod = k->consttypmod;
		p->paramcollid = k->constcollid;
		p->location = -1;
		return (Node *) p;
	}
	if (IsA(node, Query))
		return (Node *) query_tree_mutator((Query *) node, qs_fold_param_mutator, context, 0);
	return expression_tree_mutator(node, qs_fold_param_mutator, context);
}

static Node *
qs_fold_mutator(Node *node, void *context)
{
	Node	   *out;
	Oid			funcid = InvalidOid;
	int			flags = 0;
	MemoryContext old = CurrentMemoryContext;
	Node	   *volatile folded = NULL;
	volatile bool failed = false;

	if (node == NULL)
		return NULL;
	if (IsA(node, Query))
		return (Node *) query_tree_mutator((Query *) node, qs_fold_mutator, context, 0);

	/* the arguments first: a folded argument is a Const */
	out = expression_tree_mutator(node, qs_fold_mutator, context);

	if (IsA(out, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) out;

		if (op->opretset || !qs_all_const(op->args))
			return out;
		funcid = get_opcode(op->opno);
	}
	else if (IsA(out, FuncExpr))
	{
		FuncExpr   *f = (FuncExpr *) out;

		if (f->funcretset || f->funcvariadic || !qs_all_const(f->args))
			return out;
		funcid = f->funcid;
	}
	else if (IsA(out, SQLValueFunction))
	{
		if (!qs_fold_sqlvalue_ok(((SQLValueFunction *) out)->op))
			return out;
		flags = QS_FOLD_CLOCK | QS_FOLD_ZONE;
	}
	else
		return out;

	if (!qs_fold_type_ok(exprType(out)))
		return out;
	if (OidIsValid(funcid) && get_func_prokind(funcid) == PROKIND_FUNCTION)
	{
		char		vol = func_volatile(funcid);
		int			idx;

		if (vol == PROVOLATILE_STABLE)
		{
			idx = qs_fold_stable_index(funcid);
			if (idx < 0)
				return out;
			flags |= QS_FOLD_ZONE;
			if (idx < QS_FOLD_CLOCK_PROCS)
				flags |= QS_FOLD_CLOCK;
		}
		else if (vol != PROVOLATILE_IMMUTABLE)
			return out;
	}
	else if (!IsA(out, SQLValueFunction))
		return out;

	/* an immutable function over a stable value is as stable as its argument */
	if (IsA(out, OpExpr) ? qs_has_marked(((OpExpr *) out)->args) : qs_has_marked(IsA(out, FuncExpr) ?
																	   ((FuncExpr *) out)->args : NIL))
		flags |= QS_FOLD_CLOCK | QS_FOLD_ZONE;

	PG_TRY();
	{
		Expr	   *e = evaluate_expr((Expr *) out, exprType(out), exprTypmod(out), exprCollation(out));

		if (e != NULL && IsA(e, Const))
			folded = (Node *) e;
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		if (qs_must_rethrow(ed->sqlerrcode))
			qs_rethrow(ed);
		FlushErrorState();
		failed = true;
	}
	PG_END_TRY();

	if (failed || folded == NULL)
		return out;
	/*
	 * A stable value (the clock, the TimeZone) is not written into the mirror
	 * statement: the mirror gets a parameter, and its value is evaluated again
	 * when the plan starts (qs_fold_bind), in the transaction that runs it. The
	 * constant keeps a marker in its location (QS_FOLD_MARK) that
	 * qs_fold_param_mutator finds. The walk sees the constant, as it always did.
	 * A value that is NULL or not finite stays a constant, with the guard
	 * (qs_fold_check).
	 */
	if ((flags & (QS_FOLD_CLOCK | QS_FOLD_ZONE)) && qs_fold_param_ok((Const *) folded))
	{
		qs_fold_list = lappend(qs_fold_list, copyObject(node));
		((Const *) folded)->location = QS_FOLD_MARK(list_length(qs_fold_list) - 1);
		return (Node *) folded;
	}
	qs_fold_seen |= flags;
	return (Node *) folded;
}

/*
 * Folds the time expressions of a statement the router is about to decide on (a copy: the planner
 * has its own). Returns the folded copy.
 */
static Query *
qs_fold_query(Query *q)
{
	qs_fold_seen = 0;
	qs_fold_list = NIL;
	return (Query *) qs_fold_mutator((Node *) q, NULL);
}

/*
 * The values of the mirror's parameters, when the plan starts: each unfolded expression is evaluated
 * again, in this transaction and in this session's TimeZone, as PostgreSQL would evaluate it (the
 * plan was made from the same expression, so its types and constructs are the ones the walk proved).
 * Built in the query's context; the mirror's pg_duckdb scan keeps the list until the query ends.
 */
static bool
qs_fold_bind(QsScanState *st, EState *estate, char *why, size_t whylen)
{
	MemoryContext old = MemoryContextSwitchTo(estate->es_query_cxt);
	ParamListInfo pl = makeParamList(list_length(st->fold_params));
	ListCell   *lc;
	int			i = 0;
	volatile bool ok = true;

	PG_TRY();
	{
		foreach(lc, st->fold_params)
		{
			Expr	   *orig = (Expr *) lfirst(lc);
			Expr	   *e = evaluate_expr(orig, exprType((Node *) orig), exprTypmod((Node *) orig),
										  exprCollation((Node *) orig));
			Const	   *c;
			ParamExternData *prm = &pl->params[i];

			if (e == NULL || !IsA(e, Const))
				ereport(ERROR, (errmsg("a time value could not be evaluated")));
			c = (Const *) e;
			prm->value = c->constvalue;
			prm->isnull = c->constisnull;
			prm->pflags = PARAM_FLAG_CONST;
			prm->ptype = c->consttype;
			i++;
		}
		MemoryContextSwitchTo(old);
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		if (qs_must_rethrow(ed->sqlerrcode))
			qs_rethrow(ed);
		FlushErrorState();
		snprintf(why, whylen, "a time value folded at plan time could not be evaluated: %s", ed->message);
		ok = false;
	}
	PG_END_TRY();
	if (ok)
		st->fold_pl = pl;
	return ok;
}

/* what the decision folded, as the plan must be checked against it when it runs (qs_fold_check) */
static void
qs_fold_stamp(void)
{
	const char *zone = GetConfigOption("TimeZone", true, false);

	qs_fold_zone_now = (qs_fold_seen & QS_FOLD_ZONE) && zone != NULL ? pstrdup(zone) : NULL;
	qs_fold_xact_now = (qs_fold_seen & QS_FOLD_CLOCK) ?
		psprintf(INT64_FORMAT ":%u", (int64) GetCurrentTransactionStartTimestamp(), MyProc->vxid.lxid) : NULL;
}

/*
 * A plan whose folded values were made in another transaction or another TimeZone is not run: the
 * heap computes them. Returns true if the plan may run.
 */
static bool
qs_fold_check(const char *zone_then, const char *xact_then, char *why, size_t whylen)
{
	const char *zone_now = GetConfigOption("TimeZone", true, false);

	if (zone_then[0] != '\0' && (zone_now == NULL || strcmp(zone_then, zone_now) != 0))
	{
		snprintf(why, whylen, "folded in time zone \"%s\", the session's is \"%s\"", zone_then,
				 zone_now ? zone_now : "?");
		return false;
	}
	if (xact_then[0] != '\0')
	{
		char	   *xact_now = psprintf(INT64_FORMAT ":%u", (int64) GetCurrentTransactionStartTimestamp(),
										MyProc->vxid.lxid);

		if (strcmp(xact_then, xact_now) != 0)
		{
			snprintf(why, whylen, "folded in another transaction (now() was read there)");
			return false;
		}
	}
	return true;
}

static PlannedStmt *
qs_decide(Query *orig, PlannedStmt *heap, const char *query_string, int cursorOptions,
		  ParamListInfo boundParams, bool any_other)
{
	uint64		queryid = orig->queryId;
	QsCost		cost;
	QsWalk		w;
	QsDecisionCache *ce;
	bool		cheap;
	bool		lenient = false;
	char		detail[QS_DETAIL_LEN];
	ListCell   *lc;
	XLogRecPtr	now;
	Query	   *mq;
	QsSubst		subst;
	PlannedStmt *mplan = NULL;
	PlannedStmt *result;
	uint64		reg0 = 0;		/* the registry digest when the walk made its decision */
	uint64		mir0 = 0;		/* and the digest of the mirror entries it read */
	MemoryContext old;
	int			state;
	const char *state_detail;
	QsElev		elev;
	List	   *mirror_relids = NIL;
	List	   *heap_relids = NIL;
	List	   *join_cands = NIL;
	int			join_rewrites = 0;
	List	   *join_used = NIL;

	detail[0] = '\0';
	memset(&qs_work, 0, sizeof(qs_work));
	qs_cost(heap, &cost);
	/*
	 * The time expressions this decision can see as values: a copy, folded (qs_fold_query). The
	 * heap plan is the planner's own and is not touched.
	 */
	orig = qs_fold_query(orig);
	qs_fold_stamp();

#define QS_HEAP(reason, det, constructs) \
	do { qs_record(queryid, false, (reason), (det), (constructs), heap->planTree->total_cost, cost.rows); return NULL; } while (0)

	if (qs_route == QS_ROUTE_HEAP)
		QS_HEAP(QR_MODE_HEAP, NULL, NIL);
	if (orig->rowMarks != NIL || orig->hasModifyingCTE || orig->utilityStmt != NULL || qs_explain_into)
		QS_HEAP(QR_NOT_PLAIN_SELECT, NULL, NIL);
	if ((state = qs_state_blocks(&state_detail)) >= 0)
		QS_HEAP(state, state_detail, NIL);
	if (cursorOptions & CURSOR_OPT_SCROLL)
		QS_HEAP(QR_CURSOR, NULL, NIL);

	/*
	 * A DECLARE that says neither SCROLL nor NO SCROLL gets a scrollable cursor
	 * when the plan it is given can scan backward (PerformCursorOpen decides
	 * from the plan it receives, which is ours). A routed plan cannot, so the
	 * cursor would refuse a FETCH BACKWARD the heap answers. DECLARE is the only
	 * caller at the top level that passes neither this nor CURSOR_OPT_PARALLEL_OK
	 * (plain statements, PREPARE, SPI and EXPLAIN pass PARALLEL_OK; COPY and
	 * CREATE TABLE AS are heap already), so that is the test.
	 */
	if (!(cursorOptions & (CURSOR_OPT_NO_SCROLL | CURSOR_OPT_PARALLEL_OK)) &&
		ExecSupportsBackwardScan(heap->planTree))
		QS_HEAP(QR_CURSOR, "the heap plan can scan backward, so the cursor would be scrollable", NIL);
	if (qs_is_duckdb_scan(heap->planTree))
		QS_HEAP(QR_NOT_MIRRORED, "the statement is not a heap statement", NIL);

	if (any_other)
		QS_HEAP(QR_NOT_MIRRORED, "also reads a relation that is not registered", NIL);

	ce = qs_cache_get(queryid);
	if (ce && ce->negative && !(qs_route == QS_ROUTE_MIRROR && qs_allow_unsafe))
	{
		/* a long detail is cut so that the mark always fits: it is what says the mirror was not asked */
		snprintf(detail, sizeof(detail), "%.*s (remembered)",
				 (int) (sizeof(detail) - sizeof(" (remembered)")), ce->detail);
		QS_HEAP(ce->reason, detail, NIL);
	}

	cheap = qs_route != QS_ROUTE_MIRROR &&
		heap->planTree->total_cost < qs_min_cost && cost.rows < qs_min_rows;
	if (cheap)
	{
		snprintf(detail, sizeof(detail), "cost %.0f under %.0f, %.0f rows from mirrored tables under %.0f",
				 heap->planTree->total_cost, qs_min_cost, cost.rows, qs_min_rows);

		/*
		 * A cheap generic plan would be reused for every later value of its
		 * parameters, including the ones that make the statement expensive.
		 * Unless every mirrored scan is a one-row lookup whatever the value,
		 * price it out so that the plan cache keeps asking with the values.
		 */
		if (boundParams == NULL && qs_prefer_custom && qs_route != QS_ROUTE_SHADOW &&
			cost.max_scan_rows > 1.0 && !(ce && ce->no_params))
		{
			qs_analyse(orig, &w);
			if (w.has_extern_param && w.constructs == NIL && w.n_unmirrored == 0 && w.mirrors != NIL)
			{
				heap->planTree->total_cost += QS_GENERIC_PENALTY;
				QS_HEAP(QR_GENERIC_PLAN, "priced out so that custom plans are kept", NIL);
			}
			if (!w.has_extern_param && (ce = qs_cache_put(queryid)) != NULL)
				ce->no_params = true;
		}
		QS_HEAP(QR_CHEAP, detail, NIL);
	}

	qs_analyse(orig, &w);
	if (w.mirrors == NIL && w.n_unmirrored == 0)
		return NULL;			/* reads no table: nobody's business */
	/* what the rest of the decision depends on, as it is now (see qs_decision_moved) */
	reg0 = qs_registry_fp;
	mir0 = qs_mirrors_digest(w.mirrors);
	if (w.n_unmirrored > 0)
	{
		QsConstruct *c = NULL;

		foreach(lc, w.constructs)
		{
			c = (QsConstruct *) lfirst(lc);
			if (strcmp(c->kind, "relation") == 0)
				break;
		}
		snprintf(detail, sizeof(detail), "%s: %s", c ? c->ident : "?", (c && c->detail) ? c->detail : "");
		QS_HEAP(QR_NOT_MIRRORED, detail, w.constructs);
	}
	if (w.constructs != NIL)
	{
		QsConstruct *c = (QsConstruct *) linitial(w.constructs);

		snprintf(detail, sizeof(detail), "%s %s%s%s%s", c->kind, c->ident,
				 c->detail ? " (" : "", c->detail ? c->detail : "", c->detail ? ")" : "");
		if (list_length(w.constructs) > 1)
			snprintf(detail + strlen(detail), sizeof(detail) - strlen(detail), " and %d more",
					 list_length(w.constructs) - 1);
		if (qs_route == QS_ROUTE_MIRROR && qs_allow_unsafe)
			lenient = true;
		else
			QS_HEAP(QR_UNSAFE, detail, w.constructs);	/* not remembered: the walk is cheap and its list is the product */
	}
	if (w.has_extern_param)
	{
		bool		bound = boundParams != NULL && boundParams->paramFetch == NULL;
		int			p = -1;

		while (bound && (p = bms_next_member(w.params, p)) >= 0)
			if (p <= 0 || p > boundParams->numParams ||
				!(boundParams->params[p - 1].pflags & PARAM_FLAG_CONST))
				bound = false;
		if (!bound)
		{
			if (qs_prefer_custom && qs_route != QS_ROUTE_SHADOW && !lenient)
			{
				heap->planTree->total_cost += QS_GENERIC_PENALTY;
				QS_HEAP(QR_GENERIC_PLAN, "priced out so that custom plans are kept", NIL);
			}
			QS_HEAP(QR_GENERIC_PLAN, NULL, NIL);
		}
	}

	/*
	 * Freshness is a fact about the moment of execution, and a plan may be
	 * kept: the routed plan checks it when it starts (qs_begin_scan). Shadow
	 * mode never executes one, so it reports it here.
	 */
	if (qs_route == QS_ROUTE_SHADOW)
	{
		now = qs_current_lsn();
		foreach(lc, w.mirrors)
		{
			QsMirror   *wm = (QsMirror *) lfirst(lc);
			QsApplied	st;
			XLogRecPtr	last;
			XLogRecPtr	applied = qs_applied_at(wm, &st, &last);

			if (!qs_fresh_at(wm, applied, last, st, now, detail, sizeof(detail)))
				QS_HEAP(qs_stale_reason(detail, sizeof(detail), st), detail, NIL);
		}
	}

	/* the executor will say so properly; do not even ask the mirror */
	if (!ExecCheckPermissions(heap->rtable, heap->permInfos, false))
		QS_HEAP(QR_NO_PRIVILEGE, NULL, NIL);

	/* and a role that is not a superuser is given the mirror only where DuckDB is confined */
	if (!qs_mirror_allowed(detail, sizeof(detail)))
		QS_HEAP(QR_UNCONFINED, detail, NIL);

	/*
	 * Freshness, now: planning the mirror's statement is what fixes the lake
	 * snapshot it will read (see qs_pin), so the mirror has to have reached
	 * what this statement can see BEFORE pg_duckdb is asked. It is given
	 * quicksilver.freshness_wait to. A mirror nobody reports an LSN for (the
	 * primary has none; a halted table) ends here too, without a failed plan
	 * to remember for a minute. The routed plan does not ask again when it
	 * starts, unless it is kept and run in a later transaction.
	 */
	if (qs_route != QS_ROUTE_SHADOW)
	{
		List	   *heaps = NIL;
		int			stale;

		foreach(lc, w.mirrors)
			heaps = lappend_oid(heaps, ((QsMirror *) lfirst(lc))->heap);
		/* the position this statement can see is taken once, however often it is decided */
		if (qs_decide_now == InvalidXLogRecPtr)
			qs_decide_now = qs_current_lsn();
		stale = qs_gate(heaps, qs_decide_now, false, true, heap->planTree->total_cost, detail, sizeof(detail));
		if (stale >= 0)
			QS_HEAP(stale, detail, NIL);
		qs_gated_waited_ms = qs_waited_ms;
		qs_pin();
	}

	/*
	 * The session's lakes, the first time it routes. After the gate, so that
	 * a first statement can wait for its mirror like any other; and since
	 * attaching runs a statement in DuckDB, which can deliver an invalidation
	 * of the registry this decision points into, a registry that moved under
	 * it sends the decision round again (it does not attach twice).
	 */
	if (!qs_lakes_attached && qs_lakes != NIL &&
		(qs_attach_retry_at == 0 || GetCurrentTimestamp() >= qs_attach_retry_at))
	{
		(void) qs_attach_lakes(false);
		if (qs_decision_moved(reg0, mir0, w.mirrors))
		{
			qs_registry_moved = true;
			if (!qs_decide_again)
			{
				/*
				 * The caller comes straight back, and the decision it makes builds mirror
				 * relations, which qs_build_mirror refuses while DuckDB works in this
				 * transaction (the attach just ran). The attach is ended here, so the
				 * retry can wait for and build what it needs; the lakes stay attached.
				 */
				if (qs_duck_used)
					(void) qs_duck_end(false);
				return NULL;	/* not a decision yet: the caller comes straight back */
			}
			QS_HEAP(QR_REGISTRY_CHANGED, NULL, NIL);
		}
	}
	/*
	 * A lake this node cannot attach is the heap's, and says why: the mirror
	 * relations over it would not plan, and the planner's answer would be
	 * the less useful "could not plan it" (docs/40, "Promotion").
	 */
	if (!qs_lakes_attached && qs_lakes != NIL)
		QS_HEAP(QR_LAKE_NOT_ATTACHED, qs_attach_problem, NIL);

	/*
	 * Not qs_generation: that moves with every relcache invalidation in the
	 * database (an autovacuum of any table), and a statement would stay on
	 * the heap for no reason. What matters is whether the registry this
	 * decision was made from is still the one in force.
	 */
	mq = copyObject(orig);
	memset(&subst, 0, sizeof(subst));
	subst.params = boundParams;
	/*
	 * The equalities of uuid columns in a join that the join domains can
	 * compare as companions. Found here, in the copy, before the substitution
	 * changes the range table; rewritten after it, when the mirror subqueries
	 * carry the companions.
	 */
	if (qs_join_domains && OidIsValid(qs_joins_relid) && qs_join_rows != NIL && mq->jointree != NULL)
		qs_join_query(mq, &join_cands);
	subst.companions = join_cands != NIL;
	/*
	 * The mirror views the statement comes through are locked here, without waiting, and the lock is
	 * held to the end of the transaction: a DROP or a replacement of a view waits for the statements
	 * that read it, as it did when the statement named the views (qs_build_mirror_body takes the
	 * names out of the statement, so qs_lock_query no longer sees them). A view another session holds
	 * is the heap's answer, below.
	 */
	foreach(lc, w.mirrors)
	{
		QsMirror   *vm = (QsMirror *) lfirst(lc);

		if (vm->usable && OidIsValid(vm->mirror) &&
			!ConditionalLockRelationOid(vm->mirror, AccessShareLock))
		{
			subst.blocked = vm->mirror;
			break;
		}
	}
	if (!OidIsValid(subst.blocked))
		qs_subst_query(mq, &subst);
	if (OidIsValid(subst.blocked))
	{
		/*
		 * A mirror relation another session holds (a replay in progress): the heap answers, and
		 * the next statement looks again. Not remembered, so it is not a fact about the mirror.
		 */
		QsMirror   *bm = NULL;
		const char *bname = NULL;

		foreach(lc, w.mirrors)
			if (((QsMirror *) lfirst(lc))->mirror == subst.blocked)
				bm = (QsMirror *) lfirst(lc);
		if (bm != NULL)
			bname = bm->heapname;
		if (bname == NULL)
			bname = get_rel_name(subst.blocked);
		snprintf(detail, sizeof(detail), "%s: mirror relation is locked by another session (not waited for)",
				 bname ? bname : "?");
		QS_HEAP(QR_NOT_MIRRORED, detail, NIL);
	}
	if (!subst.failed && w.bucket_used)
		mq = (Query *) qs_bucket_mutator((Node *) mq, NULL);
	if (!subst.failed && join_cands != NIL)
		join_rewrites = qs_join_apply(join_cands, &join_used);
	if (!subst.failed && w.has_extern_param)
		mq = (Query *) qs_param_mutator((Node *) mq, &subst);
	if (subst.failed || qs_decision_moved(reg0, mir0, w.mirrors))
	{
		qs_registry_moved = true;	/* the caller decides again, once, from the registry as it is now */
		if (!qs_decide_again)
			return NULL;
		QS_HEAP(QR_REGISTRY_CHANGED, NULL, NIL);
	}
	/* the arithmetic the mirror computes exactly (qs_widen_mutator): the statement is routed as rewritten */
	mq = (Query *) qs_widen_mutator((Node *) mq, NULL);
	/*
	 * The stable folds (the clock, the TimeZone) become parameters of the mirror statement, after the
	 * walk and the rewrites above have seen them as constants (qs_fold_param_mutator).
	 */
	qs_fold_used_now = NIL;
	if (qs_fold_list != NIL)
	{
		QsFoldParamCtx pctx;

		pctx.used = NIL;
		mq = (Query *) qs_fold_param_mutator((Node *) mq, &pctx);
		qs_fold_used_now = pctx.used;
	}
	qs_relids_walker((Node *) mq, &mirror_relids);
	/*
	 * The views are dependencies of the plan too: the walk above does not see them any more
	 * (qs_build_mirror_body), and a replaced or dropped view must plan the statement again.
	 */
	foreach(lc, w.mirrors)
	{
		QsMirror   *vm = (QsMirror *) lfirst(lc);

		if (vm->usable && OidIsValid(vm->mirror))
			mirror_relids = list_append_unique_oid(mirror_relids, vm->mirror);
	}
	qs_join_keys_now = join_rewrites;
	qs_join_used_now = join_used;
	qs_zone_flags_now = (w.zone_used ? QS_ZONE_USED : 0) | (w.zone_hour ? QS_ZONE_HOUR : 0) |
		(w.zone_cast ? QS_ZONE_CAST : 0);
	foreach(lc, w.mirrors)
		heap_relids = lappend_oid(heap_relids, ((QsMirror *) lfirst(lc))->heap);

	/*
	 * Ask pg_duckdb for a plan. It prepares the statement in DuckDB here, so
	 * a missing file, a function DuckDB does not have or a type it will not
	 * take all surface now, as an error we can turn into "heap". No
	 * subtransaction: pg_duckdb refuses to work inside one.
	 */
	old = CurrentMemoryContext;
	qs_busy = true;
	qs_duck_used = true;
	qs_elev_begin(&elev);
	PG_TRY();
	{
		if (prev_planner_hook)
			mplan = prev_planner_hook(mq, query_string, cursorOptions, NULL);
		else
			mplan = standard_planner(mq, query_string, cursorOptions, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		qs_busy = false;
		qs_elev_end(&elev);
		elev.on = false;
		MemoryContextSwitchTo(old);
		ed = CopyErrorData();
		if (!qs_mirror_error_ok(ed))
			qs_rethrow(ed);
		FlushErrorState();
		strlcpy(detail, ed->message, sizeof(detail));
		mplan = NULL;
		qs_lakes_attached = false;	/* whatever went wrong, attach again before the next attempt */
	}
	PG_END_TRY();
	qs_busy = false;
	qs_elev_end(&elev);

	/*
	 * In a transaction block pg_duckdb has opened a DuckDB transaction to
	 * prepare this, and would keep it to the block's end. It is ended here:
	 * the plan may never be executed, and the node prepares the statement
	 * again when it starts, in a transaction of its own that begins after
	 * the freshness check above and so reads at least what that approved.
	 */
	if (qs_in_block())
		(void) qs_duck_end(false);
	if (mplan == NULL)
	{
		/*
		 * Remembered, so that a statement the mirror cannot take does not pay
		 * for the attempt every time; but not when it happened inside a
		 * transaction block, where pg_duckdb refuses for reasons that end
		 * with the transaction.
		 */
		if (!IsTransactionBlock())
			qs_cache_negative(queryid, QR_MIRROR_PLAN_FAILED, detail, qs_negative_ttl);
		QS_HEAP(QR_MIRROR_PLAN_FAILED, detail, NIL);
	}
	if (!qs_is_duckdb_scan(mplan->planTree))
	{
		qs_cache_negative(queryid, QR_MIRROR_PLAN_FAILED, "pg_duckdb did not take the statement", qs_negative_ttl);
		QS_HEAP(QR_MIRROR_PLAN_FAILED, "pg_duckdb did not take the statement", NIL);
	}

	if (qs_route == QS_ROUTE_MIRROR)
		snprintf(detail, sizeof(detail), "quicksilver.route = mirror%s", lenient ? ", unsafe constructs allowed" : "");
	else if (cost.rows >= qs_min_rows)
		snprintf(detail, sizeof(detail), "%.0f rows from mirrored tables, over %.0f", cost.rows, qs_min_rows);
	else
		snprintf(detail, sizeof(detail), "cost %.0f, over %.0f", heap->planTree->total_cost, qs_min_cost);

	if (qs_route == QS_ROUTE_SHADOW)
	{
		char		why[QS_DETAIL_LEN];
		PlannedStmt *probe = copyObject(heap);

		if (qs_combine(probe, mplan, queryid, detail, false, why, sizeof(why), mirror_relids, heap_relids) == NULL)
			QS_HEAP(QR_OUTPUT_MISMATCH, why, NIL);
		QS_HEAP(QR_SHADOW, detail, NIL);
	}
	{
		char		why[QS_DETAIL_LEN];
		double		heap_cost = heap->planTree->total_cost;

		result = qs_combine(heap, mplan, queryid, detail, lenient, why, sizeof(why), mirror_relids, heap_relids);
		if (result == NULL)
		{
			qs_cache_negative(queryid, QR_OUTPUT_MISMATCH, why, -1);
			QS_HEAP(QR_OUTPUT_MISMATCH, why, NIL);
		}
		qs_record(queryid, true, QR_ROUTED, detail, lenient ? w.constructs : NIL, heap_cost, cost.rows);
	}
	qs_gated_plan = (void *) result->planTree;
	qs_gated_lxid = MyProc->vxid.lxid;
	qs_gated_stmt = GetCurrentStatementStartTimestamp();
	return result;
#undef QS_HEAP
}

/* Does the statement call a function of pg_duckdb's schema (duckdb.raw_query, duckdb.query, ...)? */
static bool
qs_duckfn_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, FuncExpr) && get_func_namespace(((FuncExpr *) node)->funcid) == *(Oid *) context)
		return true;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, qs_duckfn_walker, context, 0);
	return expression_tree_walker(node, qs_duckfn_walker, context);
}

static PlannedStmt *
qs_planner_impl(Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams);

/*
 * The planner hook. While the registry is being loaded nothing of this extension runs (a nested
 * load would reset what the outer one builds): the statement is planned as if the extension were
 * not installed. Otherwise the planning is "in" the extension, and retired registries are deleted
 * first if no planner call is on the stack (qs_retire_sweep).
 */
static PlannedStmt *
qs_planner(Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams)
{
	PlannedStmt *result = NULL;

	if (qs_loading)
	{
		if (prev_planner_hook)
			return prev_planner_hook(parse, query_string, cursorOptions, boundParams);
		return standard_planner(parse, query_string, cursorOptions, boundParams);
	}
	qs_retire_sweep();
	qs_recycle_point(parse->commandType);
	qs_in_ext++;
	qs_pinned++;
	PG_TRY();
	{
		result = qs_planner_impl(parse, query_string, cursorOptions, boundParams);
	}
	PG_FINALLY();
	{
		qs_pinned--;
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static PlannedStmt *
qs_planner_impl(Query *parse, const char *query_string, int cursorOptions, ParamListInfo boundParams)
{
	PlannedStmt *heap;
	PlannedStmt *routed;
	Query	   *orig = NULL;
	int			attempt;
	bool		any_other = false;
	bool		installed = false;
	List	   *deps = NIL;

	if (qs_route != QS_ROUTE_OFF && !qs_busy && parse->commandType == CMD_SELECT &&
		IsTransactionState() && !IsInParallelMode() && OidIsValid(MyDatabaseId))
	{
		qs_ensure_loaded();

		if (qs_installed && hash_get_num_entries(qs_mirror_hash) > 0)
		{
			QsRels		rels = {0, 0, NIL};

			/* a statement that reads no mirrored table costs this walk and nothing else */
			qs_rels_walker((Node *) parse, &rels);
			if (rels.mirrored > 0)
			{
				orig = copyObject(parse);	/* the planner scribbles on its input */
				any_other = rels.other > 0;
				deps = rels.mirror_oids;
			}
		}
		installed = qs_installed;
	}

	/*
	 * Somebody else using DuckDB in this transaction: a function of
	 * pg_duckdb's schema here, or below a statement pg_duckdb plans itself.
	 * See qs_duck_foreign.
	 */
	if (qs_route != QS_ROUTE_OFF && !qs_busy && !qs_duck_foreign && IsTransactionState() && qs_in_block())
	{
		Oid			nsp = get_namespace_oid("duckdb", true);

		if (OidIsValid(nsp) && qs_duckfn_walker((Node *) parse, &nsp))
			qs_duck_foreign = true;
	}

	if (prev_planner_hook)
		heap = prev_planner_hook(parse, query_string, cursorOptions, boundParams);
	else
		heap = standard_planner(parse, query_string, cursorOptions, boundParams);
	if (!qs_busy && heap->planTree &&
		(qs_is_duckdb_scan(heap->planTree) || qs_is_duckdb_scan(outerPlan(heap->planTree))))
		qs_duck_foreign = true;

	/*
	 * A plan that is kept (a prepared statement without parameters is planned
	 * once) must be thrown away when the decision behind it could change:
	 * the registry for every SELECT, since registering a table makes it a
	 * candidate; the allowlist and the mirror relations for the candidates.
	 * The plan cache does that for any relation listed here.
	 */
	if (installed && heap->commandType == CMD_SELECT && heap->utilityStmt == NULL)
	{
		heap->relationOids = list_append_unique_oid(heap->relationOids, qs_mirrors_relid);
		if (OidIsValid(qs_joins_relid))
			heap->relationOids = list_append_unique_oid(heap->relationOids, qs_joins_relid);
		if (orig != NULL)
		{
			heap->relationOids = list_append_unique_oid(heap->relationOids, qs_allowlist_relid);
			heap->relationOids = qs_append_valid(heap->relationOids, qs_allowover_relid);
			heap->relationOids = qs_append_valid(heap->relationOids, qs_deleted_relid);
			heap->relationOids = list_concat_unique_oid(heap->relationOids, deps);
		}
	}
	if (orig == NULL)
		return heap;
	/*
	 * A decision that finds the registry really changed under it (qs_decision_moved) is made again,
	 * from the registry as it is now. An invalidation that changed nothing it depends on never gets
	 * here. The last attempt says so in the record, and the statement is the heap's.
	 */
	qs_decide_now = InvalidXLogRecPtr;
	routed = NULL;
	for (attempt = 1; attempt <= QS_DECIDE_ATTEMPTS; attempt++)
	{
		qs_registry_moved = false;
		qs_decide_again = (attempt == QS_DECIDE_ATTEMPTS);
		routed = qs_decide(orig, heap, query_string, cursorOptions, boundParams, any_other);
		if (routed != NULL || !qs_registry_moved)
			break;
		qs_ensure_loaded();
		if (!qs_installed)
			break;
	}
	qs_decide_again = false;
	qs_registry_moved = false;
	return routed ? routed : heap;
}

/* ---------------------------------------------------------------- nesting */

static void
qs_ExecutorRun(QueryDesc *queryDesc, ScanDirection direction, uint64 count, bool execute_once)
{
	qs_nesting++;
	qs_in_ext++;
	PG_TRY();
	{
		if (prev_ExecutorRun)
			prev_ExecutorRun(queryDesc, direction, count, execute_once);
		else
			standard_ExecutorRun(queryDesc, direction, count, execute_once);
	}
	PG_FINALLY();
	{
		qs_nesting--;
		qs_in_ext--;
	}
	PG_END_TRY();
}

/*
 * A statement whose plan is cached is not planned again, so the recycle point of the planner
 * (qs_recycle_point) does not see it: this is the point for it. It comes before pg_duckdb's
 * executor start hook, which marks a statement that is not a DuckDB plan as not top level, so
 * the statement is still top level here if it is one at all (qs_in_ext is 0 outside a run).
 */
static void
qs_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	if (queryDesc->operation == CMD_SELECT)
		qs_recycle_point(CMD_SELECT);
	if (prev_ExecutorStart)
		prev_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
}

static void
qs_ExecutorFinish(QueryDesc *queryDesc)
{
	qs_nesting++;
	qs_in_ext++;
	PG_TRY();
	{
		if (prev_ExecutorFinish)
			prev_ExecutorFinish(queryDesc);
		else
			standard_ExecutorFinish(queryDesc);
	}
	PG_FINALLY();
	{
		qs_nesting--;
		qs_in_ext--;
	}
	PG_END_TRY();
}

static void
qs_ProcessUtility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree,
				  ProcessUtilityContext context, ParamListInfo params,
				  QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *stmt = pstmt->utilityStmt;

	/*
	 * A statement planned under a utility command is somebody's body (DO,
	 * CALL, CREATE TABLE AS, COPY) and stays on the heap. EXPLAIN, EXECUTE
	 * and DECLARE CURSOR are the three that only carry a client's SELECT.
	 */
	bool		transparent = IsA(stmt, ExplainStmt) || IsA(stmt, ExecuteStmt) ||
		IsA(stmt, DeclareCursorStmt) || IsA(stmt, PrepareStmt) || IsA(stmt, FetchStmt) ||
		IsA(stmt, TransactionStmt) || IsA(stmt, VariableSetStmt);

	if (IsA(stmt, CallStmt) && ((CallStmt *) stmt)->funcexpr &&
		get_func_namespace(((CallStmt *) stmt)->funcexpr->funcid) == get_namespace_oid("duckdb", true))
		qs_duck_foreign = true;
	if (!transparent)
		qs_nesting++;
	qs_in_ext++;
	PG_TRY();
	{
		if (prev_ProcessUtility)
			prev_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		if (!transparent)
			qs_nesting--;
		qs_in_ext--;
	}
	PG_END_TRY();
}

static void
qs_ExplainOneQuery(Query *query, int cursorOptions, IntoClause *into, ExplainState *es,
				   const char *queryString, ParamListInfo params, QueryEnvironment *queryEnv)
{
	bool		save_into = qs_explain_into;

	qs_last.fresh = false;
	qs_explain_into = (into != NULL);
	qs_in_ext++;
	PG_TRY();
	{
		if (prev_ExplainOneQuery)
			prev_ExplainOneQuery(query, cursorOptions, into, es, queryString, params, queryEnv);
		else
		{
			PlannedStmt *plan;
			instr_time	planstart,
						planduration;
			BufferUsage bufusage_start,
						bufusage;

			if (es->buffers)
				bufusage_start = pgBufferUsage;
			INSTR_TIME_SET_CURRENT(planstart);
			plan = pg_plan_query(query, queryString, cursorOptions, params);
			INSTR_TIME_SET_CURRENT(planduration);
			INSTR_TIME_SUBTRACT(planduration, planstart);
			if (es->buffers)
			{
				memset(&bufusage, 0, sizeof(BufferUsage));
				BufferUsageAccumDiff(&bufusage, &pgBufferUsage, &bufusage_start);
			}
			ExplainOnePlan(plan, into, es, queryString, params, queryEnv, &planduration,
						   es->buffers ? &bufusage : NULL, NULL);
		}
	}
	PG_FINALLY();
	{
		qs_explain_into = save_into;
		qs_in_ext--;
	}
	PG_END_TRY();

	/*
	 * In text format these follow the plan. In JSON, XML or YAML the plan's
	 * group has been closed by ExplainOnePlan already, so a property written
	 * here would sit outside it and make the document invalid: there, the
	 * decision is only in quicksilver.last_decision().
	 */
	if (qs_last.fresh && !qs_last.mirror && es->format == EXPLAIN_FORMAT_TEXT)
	{
		ExplainPropertyText("Quicksilver",
							psprintf("heap (%s)", qs_reason_names[qs_last.reason]), es);
		if ((es->costs || es->verbose) && qs_last.detail[0])
			ExplainPropertyText("Quicksilver Detail", qs_last.detail, es);
	}
}

/* ================================================================ SQL-callable */

static Datum qs_changed_impl(PG_FUNCTION_ARGS);

Datum
qs_changed(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_changed_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_changed_impl(PG_FUNCTION_ARGS)
{
	TriggerData *td = (TriggerData *) fcinfo->context;

	if (!CALLED_AS_TRIGGER(fcinfo))
		elog(ERROR, "quicksilver._changed() is a trigger function");
	/* transactional, and it reaches every backend and every standby */
	CacheInvalidateRelcacheByRelid(RelationGetRelid(td->tg_relation));
	return PointerGetDatum(NULL);
}

/*
 * Remove this database's entries for relations that are no longer registered
 * heap tables. The caller holds the lock exclusively and has the registry
 * loaded; nothing here can throw.
 */
static void
qs_lsn_sweep_own(void)
{
	HASH_SEQ_STATUS seq;
	QsLsnEntry *e;

	hash_seq_init(&seq, qs_lsn_hash);
	while ((e = hash_seq_search(&seq)) != NULL)
	{
		if (e->key.dbid != MyDatabaseId)
			continue;
		if (qs_mirror_hash == NULL || hash_search(qs_mirror_hash, &e->key.relid, HASH_FIND, NULL) == NULL)
			hash_search(qs_lsn_hash, &e->key, HASH_REMOVE, NULL);
	}
}

/* Remove the entries of databases that have been dropped. True if any went. */
static bool
qs_lsn_sweep_databases(void)
{
	HASH_SEQ_STATUS seq;
	QsLsnEntry *e;
	List	   *dbs = NIL;
	List	   *dead = NIL;
	ListCell   *lc;
	bool		any = false;

	LWLockAcquire(qs_shared->lock, LW_SHARED);
	hash_seq_init(&seq, qs_lsn_hash);
	while ((e = hash_seq_search(&seq)) != NULL)
		if (e->key.dbid != MyDatabaseId)
			dbs = list_append_unique_oid(dbs, e->key.dbid);
	LWLockRelease(qs_shared->lock);
	foreach(lc, dbs)			/* a catalog lookup: not under the lock */
		if (get_database_name(lfirst_oid(lc)) == NULL)
			dead = lappend_oid(dead, lfirst_oid(lc));
	if (dead == NIL)
		return false;
	LWLockAcquire(qs_shared->lock, LW_EXCLUSIVE);
	hash_seq_init(&seq, qs_lsn_hash);
	while ((e = hash_seq_search(&seq)) != NULL)
		if (list_member_oid(dead, e->key.dbid))
		{
			hash_search(qs_lsn_hash, &e->key, HASH_REMOVE, NULL);
			any = true;
		}
	LWLockRelease(qs_shared->lock);
	return any;
}

static Datum qs_report_impl(PG_FUNCTION_ARGS, bool starting);

Datum
qs_report_applied_lsn(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_report_impl(fcinfo, false);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

/*
 * quicksilver.report_applied_lsn(heap, lsn, last_change): as above, and the mirror is the
 * table as of lsn with no change to it in (last_change, lsn]. The sidecar sends the
 * two in one call so that a statement never reads one of them from a newer report
 * than the other.
 */
Datum
qs_report_applied_lsn_last(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_report_impl(fcinfo, false);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

/*
 * quicksilver.report_starting(heap): this node's sidecar has started and will report
 * for the table, but has not yet (docs/40, "Starting"). The entry has no LSN, so nothing
 * is read; a statement may wait for the report, for QS_STARTING_WINDOW_MS. Only the
 * sidecar writes it, at its start and at the start of each attempt (go/cmd/qs-mirror,
 * blank.go), and the reporter never refreshes it.
 */
Datum
qs_report_starting(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_report_impl(fcinfo, true);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_report_impl(PG_FUNCTION_ARGS, bool starting)
{
	Oid			relid = PG_GETARG_OID(0);
	XLogRecPtr	lsn = starting ? InvalidXLogRecPtr : PG_GETARG_LSN(1);
	XLogRecPtr	last = (!starting && PG_NARGS() >= 3) ? PG_GETARG_LSN(2) : InvalidXLogRecPtr;
	QsLsnKey	key;
	QsLsnEntry *e;
	bool		found;
	bool		registered;
	bool		sweep;

	if (!qs_shared)
		ereport(ERROR, (errmsg("pg_quicksilver must be in shared_preload_libraries")));
	memset(&key, 0, sizeof(key));
	key.dbid = MyDatabaseId;
	key.relid = relid;

	/*
	 * Only a registered heap table has an entry, and an entry goes when its
	 * registration does: the table is fixed in size, and tables that were
	 * dropped, re-created or unregistered must not use it up.
	 */
	qs_ensure_loaded();
	registered = qs_installed && qs_mirror_lookup(relid) != NULL;
	sweep = qs_lsn_swept != qs_load_count;
	LWLockAcquire(qs_shared->lock, LW_EXCLUSIVE);
	if (sweep || (registered && hash_get_num_entries(qs_lsn_hash) >= QS_LSN_MAX))
		qs_lsn_sweep_own();
	if (!registered)
	{
		hash_search(qs_lsn_hash, &key, HASH_REMOVE, NULL);
		LWLockRelease(qs_shared->lock);
		qs_lsn_swept = qs_load_count;
		PG_RETURN_VOID();
	}
	e = hash_search(qs_lsn_hash, &key,
					hash_get_num_entries(qs_lsn_hash) < QS_LSN_MAX ? HASH_ENTER : HASH_FIND, &found);
	if (e)
	{
		e->lsn = lsn;			/* the reporter knows; it may go backwards after a rebuild */
		e->last = last;
		e->starting = starting;
		e->at = GetCurrentTimestamp();
		e->in_recovery = RecoveryInProgress();
		e->tli = qs_node_tli();
	}
	LWLockRelease(qs_shared->lock);
	qs_lsn_swept = qs_load_count;
	if (!e && qs_lsn_sweep_databases())
	{
		/* entries of databases that no longer exist were in the way */
		LWLockAcquire(qs_shared->lock, LW_EXCLUSIVE);
		e = hash_search(qs_lsn_hash, &key,
						hash_get_num_entries(qs_lsn_hash) < QS_LSN_MAX ? HASH_ENTER : HASH_FIND, &found);
		if (e)
		{
			e->lsn = lsn;
			e->last = last;
			e->starting = starting;
			e->at = GetCurrentTimestamp();
			e->in_recovery = RecoveryInProgress();
			e->tli = qs_node_tli();
		}
		LWLockRelease(qs_shared->lock);
	}
	if (!e)
		ereport(ERROR, (errmsg("too many mirrored relations (%d)", QS_LSN_MAX)));
	/* whoever is waiting for this mirror looks again now */
	ConditionVariableBroadcast(&qs_shared->reported);
	PG_RETURN_VOID();
}

/*
 * quicksilver.report_join_complete(heap, column, complete): this node's report of a join
 * domain column (docs/40, "Join keys"). Shared memory of this server, so a report made on
 * one node says nothing about another. Only a standby reports complete: a node that is not
 * the sidecar (go/cmd/qs-mirror, extension.go) reports incomplete on a node that is no
 * longer a standby, so that a promoted node does not keep the reports of its standby days.
 */
Datum
qs_report_join_complete(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Name		column = PG_GETARG_NAME(1);
	bool		complete = PG_GETARG_BOOL(2);
	QsJoinKey	key;
	QsJoinEntry *e;
	bool		found;

	if (!qs_shared)
		ereport(ERROR, (errmsg("pg_quicksilver must be in shared_preload_libraries")));
	memset(&key, 0, sizeof(key));
	key.dbid = MyDatabaseId;
	key.relid = relid;
	strlcpy(key.column, NameStr(*column), sizeof(key.column));
	LWLockAcquire(qs_shared->lock, LW_EXCLUSIVE);
	if (!complete)
	{
		if (hash_search(qs_join_hash, &key, HASH_REMOVE, NULL) != NULL)
			pg_atomic_fetch_add_u64(&qs_shared->join_gen, 1);
	}
	else
	{
		e = hash_search(qs_join_hash, &key, HASH_ENTER_NULL, &found);
		if (e == NULL)
		{
			LWLockRelease(qs_shared->lock);
			ereport(ERROR, (errmsg("too many complete join domain columns (%d)", QS_JOIN_MAX)));
		}
		if (!found)
		{
			e->epoch = ++qs_shared->join_seq;
			pg_atomic_fetch_add_u64(&qs_shared->join_gen, 1);
		}
	}
	LWLockRelease(qs_shared->lock);
	PG_RETURN_VOID();
}

static Datum qs_mirror_status_impl(PG_FUNCTION_ARGS);

Datum
qs_mirror_status(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_mirror_status_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_mirror_status_impl(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	HASH_SEQ_STATUS seq;
	QsMirror   *m;
	XLogRecPtr	now;

	InitMaterializedSRF(fcinfo, 0);
	qs_ensure_loaded();
	if (!qs_installed)
		PG_RETURN_VOID();
	now = qs_current_lsn();
	hash_seq_init(&seq, qs_mirror_hash);
	while ((m = hash_seq_search(&seq)) != NULL)
	{
		Datum		values[9];
		bool		nulls[9] = {0};
		QsApplied	st;
		XLogRecPtr	last;
		XLogRecPtr	applied = qs_applied_at(m, &st, &last);	/* the one read: applied and fresh agree */
		char		why[QS_DETAIL_LEN] = "";
		bool		fresh = qs_fresh_at(m, applied, last, st, now, why, sizeof(why));
		StringInfoData cols;
		int			i;

		initStringInfo(&cols);
		for (i = 0; i < m->natts; i++)
			if (m->col_ok && !m->col_ok[i] && m->col_why[i] && strcmp(m->col_why[i], "dropped") != 0)
				appendStringInfo(&cols, "%s%s: %s", cols.len ? "; " : "",
								 get_attname(m->heap, i + 1, true), m->col_why[i]);
		values[0] = ObjectIdGetDatum(m->heap);
		values[1] = ObjectIdGetDatum(m->mirror);
		values[2] = BoolGetDatum(m->usable);
		if (m->reason)
			values[3] = CStringGetTextDatum(m->reason);
		else
			nulls[3] = true;
		if (cols.len)
			values[4] = CStringGetTextDatum(cols.data);
		else
			nulls[4] = true;
		if (applied != InvalidXLogRecPtr)
			values[5] = LSNGetDatum(applied);
		else
			nulls[5] = true;
		values[6] = LSNGetDatum(now);
		values[7] = BoolGetDatum(fresh);
		if (why[0])
			values[8] = CStringGetTextDatum(why);
		else
			nulls[8] = true;
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	PG_RETURN_VOID();
}

/* quicksilver.attach_lakes(): for a session that reads a mirror relation by name */
static Datum qs_attach_lakes_sql_impl(PG_FUNCTION_ARGS);

Datum
qs_attach_lakes_sql(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_attach_lakes_sql_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_attach_lakes_sql_impl(PG_FUNCTION_ARGS)
{
	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("quicksilver.attach_lakes() is for superusers"),
				 errdetail("It attaches the lakes in this session's DuckDB for a role that reads a mirror relation by name.")));
	qs_ensure_loaded();
	qs_duck_foreign = true;
	PG_RETURN_INT32(qs_installed ? qs_attach_lakes(true) : 0);
}

/* quicksilver.unsafe_constructs(sql): the constructs that keep a statement on the heap */
static Datum qs_check_impl(PG_FUNCTION_ARGS);

Datum
qs_check(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_check_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_check_impl(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char	   *sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
	List	   *raw;
	List	   *rewritten;
	Oid		   *ptypes = NULL;
	int			nparams = 0;
	QsWalk		w;
	ListCell   *lc;
	Datum		values[3];
	bool		nulls[3];

	InitMaterializedSRF(fcinfo, 0);
	qs_ensure_loaded();
	if (!qs_installed)
		ereport(ERROR, (errmsg("pg_quicksilver's tables are missing from this database")));
	memset(&w, 0, sizeof(w));
	raw = pg_parse_query(sql);
	if (list_length(raw) != 1)
		qs_add(&w, "feature", "not_select", "not exactly one statement");
	else
	{
		rewritten = pg_analyze_and_rewrite_varparams(linitial_node(RawStmt, raw), sql, &ptypes, &nparams, NULL);
		if (list_length(rewritten) != 1)
			qs_add(&w, "feature", "not_select", "rewrites to several statements");
		else
			qs_analyse(qs_fold_query(linitial_node(Query, rewritten)), &w);
	}
	foreach(lc, w.constructs)
	{
		QsConstruct *c = (QsConstruct *) lfirst(lc);

		memset(nulls, 0, sizeof(nulls));
		values[0] = CStringGetTextDatum(c->kind);
		values[1] = CStringGetTextDatum(c->ident);
		if (c->detail)
			values[2] = CStringGetTextDatum(c->detail);
		else
			nulls[2] = true;
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	PG_RETURN_VOID();
}

static Datum qs_last_decision_impl(PG_FUNCTION_ARGS);

Datum
qs_last_decision(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_last_decision_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_last_decision_impl(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Datum		values[7];
	bool		nulls[7] = {0};

	InitMaterializedSRF(fcinfo, 0);
	if (!qs_last.valid)
		PG_RETURN_VOID();
	values[0] = CStringGetTextDatum(qs_last.mirror ? "mirror" : "heap");
	values[1] = CStringGetTextDatum(qs_reason_names[qs_last.reason]);
	values[2] = CStringGetTextDatum(qs_last.detail);
	values[3] = DirectFunctionCall1(jsonb_in, CStringGetDatum(qs_last.constructs.data ? qs_last.constructs.data : "[]"));
	values[4] = Int64GetDatum((int64) qs_last.queryid);
	values[5] = Float8GetDatum(qs_last.cost);
	values[6] = Float8GetDatum(qs_last.rows);
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	PG_RETURN_VOID();
}

/* quicksilver.decision_work(): what the last routing decision of this session did (see QsWork) */
Datum
qs_decision_work(PG_FUNCTION_ARGS)
{
	char		buf[256];

	snprintf(buf, sizeof(buf),
			 "{\"targets_copied\": %lld, \"fingerprint_columns\": %lld, \"nodes_serialized\": %lld, \"vars_walked\": %lld}",
			 (long long) qs_work.targets_copied, (long long) qs_work.fp_columns,
			 (long long) qs_work.nodes_serialized, (long long) qs_work.vars_walked);
	return DirectFunctionCall1(jsonb_in, CStringGetDatum(buf));
}

static Datum qs_forget_last_impl(PG_FUNCTION_ARGS);

Datum
qs_forget_last(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_forget_last_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_forget_last_impl(PG_FUNCTION_ARGS)
{
	qs_last.valid = false;
	PG_RETURN_VOID();
}

static Datum qs_decisions_impl(PG_FUNCTION_ARGS);

Datum
qs_decisions(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_decisions_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_decisions_impl(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	HASH_SEQ_STATUS seq;
	QsStatEntry *e;

	InitMaterializedSRF(fcinfo, 0);
	if (!qs_shared)
		PG_RETURN_VOID();
	LWLockAcquire(qs_shared->lock, LW_SHARED);
	hash_seq_init(&seq, qs_stat_hash);
	while ((e = hash_seq_search(&seq)) != NULL)
	{
		Datum		values[7];
		bool		nulls[7] = {0};

		if (e->key.dbid != MyDatabaseId)
			continue;
		values[0] = Int64GetDatum((int64) e->key.queryid);
		values[1] = Int64GetDatum((int64) pg_atomic_read_u64(&e->n_mirror));
		values[2] = Int64GetDatum((int64) pg_atomic_read_u64(&e->n_heap));
		values[3] = Int64GetDatum((int64) pg_atomic_read_u64(&e->n_fallback));
		values[4] = CStringGetTextDatum(e->last_mirror ? "mirror" : "heap");
		values[5] = CStringGetTextDatum(qs_reason_names[e->last_reason]);
		values[6] = CStringGetTextDatum(e->last_detail);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	LWLockRelease(qs_shared->lock);
	PG_RETURN_VOID();
}

static Datum qs_reasons_impl(PG_FUNCTION_ARGS);

Datum
qs_reasons(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_reasons_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_reasons_impl(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	int			i;

	InitMaterializedSRF(fcinfo, 0);
	if (!qs_shared)
		PG_RETURN_VOID();
	LWLockAcquire(qs_shared->lock, LW_SHARED);
	for (i = 0; i < QR_NREASONS; i++)
	{
		Datum		values[3];
		bool		nulls[3] = {0};

		values[0] = CStringGetTextDatum(i == QR_ROUTED ? "mirror" : "heap");
		values[1] = CStringGetTextDatum(qs_reason_names[i]);
		values[2] = Int64GetDatum((int64) pg_atomic_read_u64(&qs_shared->reasons[i]));
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	LWLockRelease(qs_shared->lock);
	PG_RETURN_VOID();
}

static Datum qs_reset_impl(PG_FUNCTION_ARGS);

Datum
qs_reset(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_reset_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_reset_impl(PG_FUNCTION_ARGS)
{
	HASH_SEQ_STATUS seq;
	QsStatEntry *e;

	if (!qs_shared)
		PG_RETURN_VOID();
	LWLockAcquire(qs_shared->lock, LW_EXCLUSIVE);
	hash_seq_init(&seq, qs_stat_hash);
	while ((e = hash_seq_search(&seq)) != NULL)
		hash_search(qs_stat_hash, &e->key, HASH_REMOVE, NULL);
	for (int i = 0; i < QR_NREASONS; i++)
		pg_atomic_write_u64(&qs_shared->reasons[i], 0);
	pg_atomic_write_u64(&qs_shared->dropped, 0);
	LWLockRelease(qs_shared->lock);
	PG_RETURN_VOID();
}

static Datum qs_allowlist_problems_impl(PG_FUNCTION_ARGS);

Datum
qs_allowlist_problems(PG_FUNCTION_ARGS)
{
	Datum		result = (Datum) 0;

	qs_in_ext++;
	PG_TRY();
	{
		result = qs_allowlist_problems_impl(fcinfo);
	}
	PG_FINALLY();
	{
		qs_in_ext--;
	}
	PG_END_TRY();
	return result;
}

static Datum
qs_allowlist_problems_impl(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	ListCell   *lc;

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	qs_cache_valid = false;		/* report on a fresh load */
	qs_ensure_loaded();
	foreach(lc, qs_load_problems)
	{
		Datum		values[1];
		bool		nulls[1] = {0};

		values[0] = CStringGetTextDatum((char *) lfirst(lc));
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	PG_RETURN_VOID();
}

/* ================================================================ setup */

static bool
qs_check_min_lsn(char **newval, void **extra, GucSource source)
{
	XLogRecPtr *lsn;
	bool		have_error = false;

	lsn = (XLogRecPtr *) guc_malloc(LOG, sizeof(XLogRecPtr));
	if (!lsn)
		return false;
	*lsn = InvalidXLogRecPtr;
	if (*newval && (*newval)[0] != '\0')
	{
		*lsn = pg_lsn_in_internal(*newval, &have_error);
		if (have_error)
		{
			guc_free(lsn);
			GUC_check_errdetail("\"%s\" is not a valid LSN.", *newval);
			return false;
		}
	}
	*extra = lsn;
	return true;
}

static void
qs_assign_min_lsn(const char *newval, void *extra)
{
	qs_min_applied_lsn = extra ? *(XLogRecPtr *) extra : InvalidXLogRecPtr;
}

/* A kept plan was made under the old mode; none of them may outlive it. */
static void
qs_assign_route(int newval, void *extra)
{
	if (newval != qs_route && IsUnderPostmaster && IsTransactionState())
		ResetPlanCache();
}

static Size
qs_shmem_size(void)
{
	Size		size = MAXALIGN(sizeof(QsShared));

	size = add_size(size, hash_estimate_size(qs_stats_max, sizeof(QsStatEntry)));
	size = add_size(size, hash_estimate_size(QS_LSN_MAX, sizeof(QsLsnEntry)));
	size = add_size(size, hash_estimate_size(QS_JOIN_MAX, sizeof(QsJoinEntry)));
	return size;
}

static void
qs_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
	RequestAddinShmemSpace(qs_shmem_size());
	RequestNamedLWLockTranche("pg_quicksilver", 1);
}

static void
qs_shmem_startup(void)
{
	bool		found;
	HASHCTL		ctl;

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	qs_shared = ShmemInitStruct("pg_quicksilver", sizeof(QsShared), &found);
	if (!found)
	{
		memset(qs_shared, 0, sizeof(QsShared));
		for (int i = 0; i < QR_NREASONS; i++)
			pg_atomic_init_u64(&qs_shared->reasons[i], 0);
		pg_atomic_init_u64(&qs_shared->dropped, 0);
		pg_atomic_init_u64(&qs_shared->join_gen, 0);
		ConditionVariableInit(&qs_shared->reported);
		qs_shared->lock = &(GetNamedLWLockTranche("pg_quicksilver"))->lock;
	}
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(QsStatKey);
	ctl.entrysize = sizeof(QsStatEntry);
	qs_stat_hash = ShmemInitHash("pg_quicksilver decisions", qs_stats_max, qs_stats_max, &ctl,
								 HASH_ELEM | HASH_BLOBS);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(QsLsnKey);
	ctl.entrysize = sizeof(QsLsnEntry);
	qs_lsn_hash = ShmemInitHash("pg_quicksilver applied LSNs", QS_LSN_MAX, QS_LSN_MAX, &ctl,
								HASH_ELEM | HASH_BLOBS);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(QsJoinKey);
	ctl.entrysize = sizeof(QsJoinEntry);
	qs_join_hash = ShmemInitHash("pg_quicksilver complete join columns", QS_JOIN_MAX, QS_JOIN_MAX, &ctl,
								 HASH_ELEM | HASH_BLOBS);
	LWLockRelease(AddinShmemInitLock);
}

void
_PG_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		ereport(ERROR,
				(errmsg("pg_quicksilver must be loaded via shared_preload_libraries"),
				 errhint("List it after pg_duckdb.")));

	DefineCustomEnumVariable("quicksilver.route",
							 "Where read queries on mirrored tables are answered.",
							 "off: the extension does nothing. shadow: decide and report, never act. "
							 "auto: route when safe, fresh and expensive. heap: never route. "
							 "mirror: route whenever safe and fresh, whatever the cost.",
							 &qs_route, QS_ROUTE_OFF, qs_route_options, PGC_USERSET, 0, NULL, qs_assign_route, NULL);
	DefineCustomRealVariable("quicksilver.min_cost",
							 "Route when the heap plan's total cost is at least this.", NULL,
							 &qs_min_cost, 10000.0, 0.0, DBL_MAX, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomRealVariable("quicksilver.min_rows",
							 "Route when the heap plan reads at least this many rows from mirrored tables.", NULL,
							 &qs_min_rows, 50000.0, 0.0, DBL_MAX, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("quicksilver.max_lag",
							"How far behind this node a mirror may be and still be routed to, unless its registry row says otherwise.",
							"0 (the default) is strict: a statement is routed only if its mirror has reached everything the statement "
							"can see on this node when it starts. Anything larger is an explicit choice: a routed read may then be "
							"that much WAL behind what the heap on this node would have answered.",
							&qs_max_lag_kb, 0, 0, INT_MAX, PGC_USERSET, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("quicksilver.freshness_wait",
							"The least a statement waits for its mirror to reach the position the statement can see, whatever it costs on the heap.",
							"0 (the default) leaves the wait to quicksilver.freshness_wait_fraction and quicksilver.freshness_wait_max.",
							&qs_fresh_wait_ms, 0, 0, 60000, PGC_USERSET, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomRealVariable("quicksilver.freshness_wait_fraction",
							 "A statement waits for its mirror for at most this fraction of the time its heap plan is estimated to take.",
							 "The estimate is the plan's total cost times quicksilver.ms_per_cost_unit. 0 turns the proportional wait off.",
							 &qs_wait_fraction, 0.1, 0.0, 1.0, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("quicksilver.freshness_wait_max",
							"The most a statement waits for its mirror under quicksilver.freshness_wait_fraction.", NULL,
							&qs_wait_max_ms, 500, 0, 60000, PGC_USERSET, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomRealVariable("quicksilver.ms_per_cost_unit",
							 "Milliseconds of heap execution per unit of planner cost, for the freshness wait.",
							 "Set it low: an under-estimate of the heap makes a statement wait less. "
							 "Measure it with EXPLAIN ANALYZE of the statements that matter (execution time / total cost) and take the smallest.",
							 &qs_ms_per_cost_unit, 0.005, 0.0, 1000.0, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("quicksilver.min_applied_lsn",
							   "Route only to a mirror that has applied at least this LSN (read your writes).", NULL,
							   &qs_min_applied_lsn_str, "", PGC_USERSET, 0,
							   qs_check_min_lsn, qs_assign_min_lsn, NULL);
	DefineCustomBoolVariable("quicksilver.allow_unsafe",
							 "With quicksilver.route = mirror, route statements the allowlist does not cover.",
							 "For generating and testing the allowlist only: answers may differ from the heap's.",
							 &qs_allow_unsafe, false, PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomEnumVariable("quicksilver.route_in_transaction",
							 "Route inside a transaction block where that is safe.",
							 "off: never inside a transaction block. safe (default): inside one that is READ COMMITTED, has no transaction id "
							 "(nothing written) and no savepoint open. on: the same test. The mirror's answer is taken whole when the statement "
							 "starts and DuckDB's transaction is ended with it, so a later SAVEPOINT, write or EXPLAIN finds pg_duckdb idle.",
							 &qs_route_in_xact, QS_XACT_SAFE, qs_route_in_xact_options, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("quicksilver.join_domains",
							 "Compare uuid join keys as the sidecar's integer companions where both columns are in one join domain.",
							 "off disables the rewrite entirely; the mirror then compares the uuid columns themselves.",
							 &qs_join_domains, true, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("quicksilver.prefer_custom_plans",
							 "Keep the plan cache planning routable prepared statements with their parameter values.", NULL,
							 &qs_prefer_custom, true, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("quicksilver.fallback",
							 "Answer from the heap when the mirror fails before its first row.", NULL,
							 &qs_fallback, true, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("quicksilver.log_decisions",
							 "Log every routing decision with the constructs that kept a statement on the heap.", NULL,
							 &qs_log_decisions, false, PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("quicksilver.tolerate_lost_errors",
							 "Route integer + - *, which can overflow.",
							 "Where PostgreSQL would raise \"integer out of range\", the mirror may return an answer instead: "
							 "its optimizer can rewrite the expression so that the overflow never happens.",
							 &qs_tolerate_lost_errors, false, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("quicksilver.negative_cache_ttl",
							"Seconds a statement the mirror failed on stays on the heap without asking again.", NULL,
							&qs_negative_ttl, 60, 0, 86400, PGC_USERSET, GUC_UNIT_S, NULL, NULL, NULL);
	DefineCustomIntVariable("quicksilver.stats_max",
							"Statements tracked by quicksilver.decisions.", NULL,
							&qs_stats_max, 2000, 100, 1000000, PGC_POSTMASTER, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("quicksilver.recycle_after_statements",
							"DuckDB statements the router runs on a backend's DuckDB instance before the instance is recycled. 0 turns this off.",
							"A recycle drops pg_duckdb's DuckDB database and connection (duckdb.recycle_ddb()), and the next routed "
							"statement attaches the lakes again, which costs about a quarter of a second. It is made at the start of a "
							"top-level SELECT, never inside a transaction block or a function. See docs/16 and docs/40.",
							&qs_recycle_after, RECYCLE_AFTER_DEFAULT, 0, INT_MAX, PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("quicksilver.recycle_above_mb",
							"Recycle a backend's DuckDB instance once its private memory has grown by this much since the instance was first used. 0 turns this off.",
							"Private memory is the resident memory that is not shared (/proc/self/statm), read every "
							"64 statements. It works around a leak in DuckDB and DuckLake reads (bench/upstream/ducklake-read-leak).",
							&qs_recycle_above_mb, RECYCLE_ABOVE_MB_DEFAULT, 0, INT_MAX, PGC_USERSET, GUC_UNIT_MB, NULL, NULL, NULL);
	MarkGUCPrefixReserved("quicksilver");

	EnableQueryId();
	RegisterXactCallback(qs_xact_cb, NULL);
	RegisterSubXactCallback(qs_subxact_cb, NULL);

	memset(&qs_scan_methods, 0, sizeof(qs_scan_methods));
	qs_scan_methods.CustomName = QS_SCAN_NAME;
	qs_scan_methods.CreateCustomScanState = qs_create_scan_state;
	RegisterCustomScanMethods(&qs_scan_methods);
	memset(&qs_exec_methods, 0, sizeof(qs_exec_methods));
	qs_exec_methods.CustomName = QS_SCAN_NAME;
	qs_exec_methods.BeginCustomScan = qs_begin_scan;
	qs_exec_methods.ExecCustomScan = qs_exec_scan;
	qs_exec_methods.EndCustomScan = qs_end_scan;
	qs_exec_methods.ReScanCustomScan = qs_rescan;
	qs_exec_methods.ExplainCustomScan = qs_explain_scan;

	CacheRegisterRelcacheCallback(qs_relcache_cb, (Datum) 0);
	CacheRegisterSyscacheCallback(PROCOID, qs_syscache_cb, (Datum) 0);
	CacheRegisterSyscacheCallback(OPEROID, qs_syscache_cb, (Datum) 0);
	CacheRegisterSyscacheCallback(TYPEOID, qs_syscache_cb, (Datum) 0);
	CacheRegisterSyscacheCallback(COLLOID, qs_syscache_cb, (Datum) 0);
	CacheRegisterSyscacheCallback(NAMESPACEOID, qs_syscache_cb, (Datum) 0);

	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = qs_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = qs_shmem_startup;
	prev_planner_hook = planner_hook;
	planner_hook = qs_planner;
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = qs_ExecutorStart;
	prev_ExecutorRun = ExecutorRun_hook;
	ExecutorRun_hook = qs_ExecutorRun;
	prev_ExecutorFinish = ExecutorFinish_hook;
	ExecutorFinish_hook = qs_ExecutorFinish;
	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = qs_ProcessUtility;
	prev_ExplainOneQuery = ExplainOneQuery_hook;
	ExplainOneQuery_hook = qs_ExplainOneQuery;
}
