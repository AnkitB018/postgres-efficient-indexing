#ifndef AUTOINDEX_H
#define AUTOINDEX_H

#include "nodes/execnodes.h"

/* Settings (become real configuration options later) */
#define AUTOINDEX_SCAN_THRESHOLD	5		/* seq scans before a column is "ready" */
#define AUTOINDEX_NAPTIME_MS		10000	/* how long the worker sleeps */

/* autoindex.c: the observer */
extern void AutoIndexObserveSeqScan(SeqScanState *node, int eflags);

/* autoindex_shmem.c: the tracker */
extern Size AutoIndexShmemSize(void);
extern void AutoIndexShmemInit(void);
extern int64 AutoIndexTrackerRecord(Oid dbid, Oid relid, AttrNumber attno);
extern int	AutoIndexTrackerReport(int64 threshold);

/* autoindex_worker.c: the background worker */
extern void AutoIndexWorkerRegister(void);
extern void AutoIndexWorkerMain(Datum main_arg);

#endif							/* AUTOINDEX_H */