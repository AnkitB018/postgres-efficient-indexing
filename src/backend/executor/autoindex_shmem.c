/*
 * autoindex_shmem.c
 *	  Shared-memory tracker: accumulates, per (database, table, column), how
 *	  much an index would have saved, and when that pays for building it.
 */
#include "postgres.h"

#include <math.h>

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

/* Where a tracked column is in its life */
typedef enum AutoIndexState
{
	AUTOINDEX_COUNTING,			/* collecting savings */
	AUTOINDEX_BUILDING,			/* the worker is creating the index */
	AUTOINDEX_BUILT				/* the index exists */
} AutoIndexState;

/* What we remember about it */
typedef struct AutoIndexEntry
{
	AutoIndexKey key;			/* must be first */
	int64		nscans;			/* seq scans seen with this filter */
	double		total_savings;	/* decayed sum of estimated savings */
	double		build_cost;		/* latest estimate of the cost to build */
	TimestampTz last_update;	/* when total_savings was last decayed */
	AutoIndexState state;		/* counting, building or built */
} AutoIndexEntry;

/* The lock that protects the hash table */
typedef struct AutoIndexShared
{
	LWLock		lock;
	int			tranche_id;
} AutoIndexShared;

static AutoIndexShared *shared = NULL;
static HTAB *tracker = NULL;

/* Build a key with its padding bytes zeroed (keys are compared as raw bytes) */
static void
MakeKey(AutoIndexKey *key, Oid dbid, Oid relid, AttrNumber attno)
{
	memset(key, 0, sizeof(AutoIndexKey));
	key->dbid = dbid;
	key->relid = relid;
	key->attno = attno;
}

/* How much old savings still count: 1.0 now, 0.5 after one half-life, ... */
static double
DecayFactor(TimestampTz last, TimestampTz now)
{
	double		seconds;

	if (now <= last)
		return 1.0;
	seconds = (double) (now - last) / USECS_PER_SEC;
	return exp2(-seconds / AUTOINDEX_DECAY_HALFLIFE_S);
}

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
 * Called by backends: add the estimated savings of one seq scan.
 * Returns the new (decayed) total, or -1 if the tracker is full.
 * *nscans receives the number of scans counted so far.
 */
double
AutoIndexTrackerRecord(Oid dbid, Oid relid, AttrNumber attno,
					   double savings, double build_cost, int64 *nscans)
{
	AutoIndexKey key;
	AutoIndexEntry *entry;
	bool		found;
	double		total = -1;
	TimestampTz now = GetCurrentTimestamp();

	MakeKey(&key, dbid, relid, attno);

	LWLockAcquire(&shared->lock, LW_EXCLUSIVE);

	entry = (AutoIndexEntry *) hash_search(tracker, &key, HASH_ENTER_NULL, &found);
	if (entry != NULL)
	{
		if (!found || entry->state == AUTOINDEX_BUILT)
		{
			/*
			 * A new entry, or one whose index has disappeared: the observer
			 * only calls us for columns without an index, so a BUILT entry
			 * here means someone dropped our index. Start again from zero.
			 */
			entry->nscans = 0;
			entry->total_savings = 0;
			entry->state = AUTOINDEX_COUNTING;
		}
		else
			entry->total_savings *= DecayFactor(entry->last_update, now);

		entry->nscans++;
		entry->total_savings += savings;
		entry->build_cost = build_cost;
		entry->last_update = now;

		total = entry->total_savings;
		*nscans = entry->nscans;
	}

	LWLockRelease(&shared->lock);
	return total;
}

/*
 * Called by the worker: find one column in database "dbid" whose savings
 * have paid for its index and which is still counting. Mark it as BUILDING
 * (so nobody builds it twice) and return it.
 */
bool
AutoIndexTrackerClaim(Oid dbid, Oid *relid, AttrNumber *attno)
{
	HASH_SEQ_STATUS status;
	AutoIndexEntry *entry;
	bool		claimed = false;

	LWLockAcquire(&shared->lock, LW_EXCLUSIVE);

	hash_seq_init(&status, tracker);
	while ((entry = (AutoIndexEntry *) hash_seq_search(&status)) != NULL)
	{
		if (entry->key.dbid == dbid &&
			entry->state == AUTOINDEX_COUNTING &&
			entry->total_savings >= entry->build_cost)
		{
			entry->state = AUTOINDEX_BUILDING;
			*relid = entry->key.relid;
			*attno = entry->key.attno;
			claimed = true;
			hash_seq_term(&status);		/* required when leaving a scan early */
			break;
		}
	}

	LWLockRelease(&shared->lock);
	return claimed;
}

/*
 * Called by the worker after trying to build an index for a claimed column.
 */
void
AutoIndexTrackerFinish(Oid dbid, Oid relid, AttrNumber attno,
					   AutoIndexOutcome outcome)
{
	AutoIndexKey key;
	AutoIndexEntry *entry;

	MakeKey(&key, dbid, relid, attno);

	LWLockAcquire(&shared->lock, LW_EXCLUSIVE);

	entry = (AutoIndexEntry *) hash_search(tracker, &key, HASH_FIND, NULL);
	if (entry != NULL)
	{
		switch (outcome)
		{
			case AUTOINDEX_BUILD_OK:
				entry->state = AUTOINDEX_BUILT;
				break;
			case AUTOINDEX_BUILD_FAILED:
				/* make it earn its place again, then retry */
				entry->state = AUTOINDEX_COUNTING;
				entry->nscans = 0;
				entry->total_savings = 0;
				break;
			case AUTOINDEX_TARGET_GONE:
				(void) hash_search(tracker, &key, HASH_REMOVE, NULL);
				break;
		}
	}

	LWLockRelease(&shared->lock);
}