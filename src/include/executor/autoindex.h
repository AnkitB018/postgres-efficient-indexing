#ifndef AUTOINDEX_H
#define AUTOINDEX_H

#include "nodes/execnodes.h"

/* autoindex.c: the observer */
extern void AutoIndexObserveSeqScan(SeqScanState *node, int eflags);

/* autoindex_shmem.c*/
extern Size AutoIndexShmemSize(void);
extern void AutoIndexShmemInit(void);
extern int64 AutoIndexTrackerRecord(Oid dbid, Oid relid, AttrNumber attno);


#endif