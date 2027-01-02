#ifndef AUTOINDEX_H
#define AUTOINDEX_H

#include "nodes/execnodes.h"

/* Settings (become real configuration options later) */
#define AUTOINDEX_NAPTIME_MS		10000	/* how long the worker sleeps */
#define AUTOINDEX_DATABASE			"dev"	/* the database the worker connects to */
#define AUTOINDEX_NAME_PREFIX		"autoidx_"	/* marks indexes created by us */
#define AUTOINDEX_MIN_ROWS			10000	/* ignore smaller tables */
#define AUTOINDEX_MAX_SELECTIVITY	0.10	/* ignore filters matching more than 10% */
#define AUTOINDEX_DECAY_HALFLIFE_S	100		/* savings lose half their weight in this much seconds test value only*/
#define AUTOINDEX_BTREE_FANOUT		256		/* assumed index entries per B-tree page */
#define AUTOINDEX_CLEANUP_EVERY_S	30		/* how often the worker looks for indexes to drop */
#define AUTOINDEX_UNUSED_GRACE_S	120		/* drop an index unused for this long (2 min: test value) */
#define AUTOINDEX_MAX_WRITES_PER_USE 1000	/* drop if the table gets more writes than this per index use */

/* What happened when the worker tried to build an index */
typedef enum AutoIndexOutcome
{
	AUTOINDEX_BUILD_OK,			/* index created */
	AUTOINDEX_BUILD_FAILED,		/* error (e.g. lock timeout): try again later */
	AUTOINDEX_TARGET_GONE		/* table or column no longer exists */
} AutoIndexOutcome;


/* autoindex.c: the on/off switch (setting "enable_autoindex") and the observer */
extern PGDLLIMPORT bool enable_autoindex;
extern void AutoIndexObserveSeqScan(SeqScanState *node, int eflags);


/* autoindex_shmem.c: the tracker */
extern Size AutoIndexShmemSize(void);
extern void AutoIndexShmemInit(void);
extern double AutoIndexTrackerRecord(Oid dbid, Oid relid, AttrNumber attno,
									 double savings, double build_cost,
									 int64 *nscans);
extern bool AutoIndexTrackerClaim(Oid dbid, Oid *relid, AttrNumber *attno);
extern void AutoIndexTrackerFinish(Oid dbid, Oid relid, AttrNumber attno,
								   AutoIndexOutcome outcome);

/* autoindex_worker.c: the background worker */
extern void AutoIndexWorkerRegister(void);
extern void AutoIndexWorkerMain(Datum main_arg);

#endif							/* AUTOINDEX_H */