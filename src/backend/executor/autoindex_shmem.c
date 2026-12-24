/*
 * autoindex_shmem.c
 *	  Shared-memory tracker: counts seq scans per (database, table, column).
 */
#include "postgres.h"

#include "executor/autoindex.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/hsearch.h"
#include "utils/timestamp.h"

#define AUTOINDEX_MAX_ENTRIES	1024

/* What identifies one tracked column */
typedef struct AutoIndexKey
{
	Oid			dbid;			/* database */
	Oid			relid;			/* table */
	AttrNumber	attno;			/* column number */
} AutoIndexKey;

/* What we remember about it */
typedef struct AutoIndexEntry
{
	AutoIndexKey key;			/* must be first */
	int64		nscans;			/* seq scans seen with this filter */
	TimestampTz last_seen;		/* time of the most recent one */
} AutoIndexEntry;

/* The lock that protects the hash table */
typedef struct AutoIndexShared
{
	LWLock		lock;
	int			tranche_id;
} AutoIndexShared;

static AutoIndexShared *shared = NULL;
static HTAB *tracker = NULL;

/* Called by the postmaster: how many bytes do we need? */
Size
AutoIndexShmemSize(void)
{
	return add_size(MAXALIGN(sizeof(AutoIndexShared)),
					hash_estimate_size(AUTOINDEX_MAX_ENTRIES,
									   sizeof(AutoIndexEntry)));
}

/* Called by the postmaster: create the tracker inside shared memory */
void
AutoIndexShmemInit(void)
{
	HASHCTL		info;
	bool		found;

	shared = ShmemInitStruct("AutoIndex Shared", sizeof(AutoIndexShared), &found);
	if (!found)
	{
		shared->tranche_id = LWLockNewTrancheId();
		LWLockInitialize(&shared->lock, shared->tranche_id);
	}
	LWLockRegisterTranche(shared->tranche_id, "AutoIndex");

	memset(&info, 0, sizeof(info));
	info.keysize = sizeof(AutoIndexKey);
	info.entrysize = sizeof(AutoIndexEntry);
	tracker = ShmemInitHash("AutoIndex Tracker",
							AUTOINDEX_MAX_ENTRIES, AUTOINDEX_MAX_ENTRIES,
							&info, HASH_ELEM | HASH_BLOBS);
}

/*
 * Called by backends: count one seq scan on (dbid, relid, attno).
 * Returns the new count, or -1 if the tracker is full.
 */
int64
AutoIndexTrackerRecord(Oid dbid, Oid relid, AttrNumber attno)
{
	AutoIndexKey key;
	AutoIndexEntry *entry;
	bool		found;
	int64		count = -1;

	memset(&key, 0, sizeof(key));	/* zero the padding bytes too */
	key.dbid = dbid;
	key.relid = relid;
	key.attno = attno;

	LWLockAcquire(&shared->lock, LW_EXCLUSIVE);

	entry = (AutoIndexEntry *) hash_search(tracker, &key, HASH_ENTER_NULL, &found);
	if (entry != NULL)
	{
		if (!found)
			entry->nscans = 0;	/* brand-new entry */
		entry->nscans++;
		entry->last_seen = GetCurrentTimestamp();
		count = entry->nscans;
	}

	LWLockRelease(&shared->lock);
	return count;
}

/*
 * Called by the worker: log every column with at least "threshold" scans.
 * Returns how many such columns there are.
 */
int
AutoIndexTrackerReport(int64 threshold)
{
	HASH_SEQ_STATUS status;
	AutoIndexEntry *entry;
	int			nready = 0;

	LWLockAcquire(&shared->lock, LW_SHARED);

	hash_seq_init(&status, tracker);
	while ((entry = (AutoIndexEntry *) hash_seq_search(&status)) != NULL)
	{
		if (entry->nscans >= threshold)
		{
			nready++;
			ereport(LOG,
					(errmsg("autoindex worker: ready: db %u, table %u, column %d (%lld scans)",
							entry->key.dbid, entry->key.relid,
							(int) entry->key.attno,
							(long long) entry->nscans)));
		}
	}

	LWLockRelease(&shared->lock);
	return nready;
}