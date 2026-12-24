#ifndef AUTOINDEX_H
#define AUTOINDEX_H

#include "nodes/execnodes.h"

/* Settings (become real configuration options later) */
#define AUTOINDEX_SCAN_THRESHOLD	5		/* seq scans before a column is "ready" */
#define AUTOINDEX_NAPTIME_MS		10000	/* how long the worker sleeps */
#define AUTOINDEX_DATABASE			"dev"	/* the database the worker connects to */
#define AUTOINDEX_NAME_PREFIX		"autoidx_"	/* marks indexes created by us */

/* What happened when the worker tried to build an index */
typedef enum AutoIndexOutcome
{
	AUTOINDEX_BUILD_OK,			/* index created */
	AUTOINDEX_BUILD_FAILED,		/* error (e.g. lock timeout): try again later */
	AUTOINDEX_TARGET_GONE		/* table or column no longer exists */
} AutoIndexOutcome;

/* autoindex.c: the observer */
extern void AutoIndexObserveSeqScan(SeqScanState *node, int eflags);

/* autoindex_shmem.c: the tracker */
extern Size AutoIndexShmemSize(void);
extern void AutoIndexShmemInit(void);
extern int64 AutoIndexTrackerRecord(Oid dbid, Oid relid, AttrNumber attno);
extern bool AutoIndexTrackerClaim(Oid dbid, int64 threshold,
								  Oid *relid, AttrNumber *attno);
extern void AutoIndexTrackerFinish(Oid dbid, Oid relid, AttrNumber attno,
								   AutoIndexOutcome outcome);

/* autoindex_worker.c: the background worker */
extern void AutoIndexWorkerRegister(void);
extern void AutoIndexWorkerMain(Datum main_arg);

#endif							/* AUTOINDEX_H */