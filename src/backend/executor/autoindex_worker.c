/*
 * autoindex_worker.c
 *	  Background worker that creates indexes for columns the tracker marks
 *	  as ready, and drops auto-created indexes that stop paying off.
 */
#include "postgres.h"

#include <time.h>

#include "access/xact.h"
#include "executor/autoindex.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#define AUTOINDEX_MAX_DROPS_PER_ROUND	16

/* One index chosen for dropping, with the reason (copied out of SPI memory) */
typedef struct DropCandidate
{
	char		qualname[2 * NAMEDATALEN + 8];	/* "schema"."index", already quoted */
	char		reason[160];
} DropCandidate;

/* Called once by the postmaster at startup: describe our worker. */
void
AutoIndexWorkerRegister(void)
{
	BackgroundWorker bgw;

	memset(&bgw, 0, sizeof(bgw));
	bgw.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	bgw.bgw_start_time = BgWorkerStart_RecoveryFinished;
	bgw.bgw_restart_time = 10;		/* seconds before a restart after a crash */
	snprintf(bgw.bgw_library_name, sizeof(bgw.bgw_library_name), "postgres");
	snprintf(bgw.bgw_function_name, sizeof(bgw.bgw_function_name), "AutoIndexWorkerMain");
	snprintf(bgw.bgw_name, sizeof(bgw.bgw_name), "autoindex worker");
	snprintf(bgw.bgw_type, sizeof(bgw.bgw_type), "autoindex worker");

	RegisterBackgroundWorker(&bgw);
}

/*
 * Create the index for one column, in its own transaction, and label it with
 * a comment that records when it was created and how many writes the table
 * had seen at that moment (Step 7 needs both).
 * Errors (such as a lock timeout) are caught and reported, so the worker
 * keeps running.
 */
static AutoIndexOutcome
BuildIndex(Oid relid, AttrNumber attno)
{
	volatile AutoIndexOutcome outcome = AUTOINDEX_BUILD_OK;
	MemoryContext oldcxt = CurrentMemoryContext;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();

	PG_TRY();
	{
		char	   *relname;
		char	   *attname = NULL;

		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());

		/* the table or column may have been dropped since it was counted */
		relname = get_rel_name(relid);
		if (relname != NULL)
			attname = get_attname(relid, attno, true);

		if (relname == NULL || attname == NULL)
			outcome = AUTOINDEX_TARGET_GONE;
		else
		{
			char	   *nspname = get_namespace_name(get_rel_namespace(relid));
			char	   *idxname = psprintf("%s%u_%d", AUTOINDEX_NAME_PREFIX,
										   relid, (int) attno);
			char	   *sql = psprintf("CREATE INDEX IF NOT EXISTS %s ON %s (%s)",
									   quote_identifier(idxname),
									   quote_qualified_identifier(nspname, relname),
									   quote_identifier(attname));
			long long	writes = 0;

			pgstat_report_activity(STATE_RUNNING, sql);
			ereport(LOG, (errmsg("autoindex worker: running: %s", sql)));

			if (SPI_execute(sql, false, 0) != SPI_OK_UTILITY)
				elog(ERROR, "autoindex worker: unexpected result from: %s", sql);

			/* how many rows have been written to the table so far? */
			sql = psprintf("SELECT n_tup_ins + n_tup_upd + n_tup_del "
						   "FROM pg_stat_user_tables WHERE relid = %u", relid);
			if (SPI_execute(sql, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
			{
				char	   *val = SPI_getvalue(SPI_tuptable->vals[0],
											   SPI_tuptable->tupdesc, 1);

				if (val != NULL)
					writes = strtoll(val, NULL, 10);
			}

			/* label the index: this is how Step 7 recognises it later */
			sql = psprintf("COMMENT ON INDEX %s IS 'autoindex created_at=%lld writes=%lld'",
						   quote_qualified_identifier(nspname, idxname),
						   (long long) time(NULL), writes);
			if (SPI_execute(sql, false, 0) != SPI_OK_UTILITY)
				elog(ERROR, "autoindex worker: unexpected result from: %s", sql);

			ereport(LOG, (errmsg("autoindex worker: created index \"%s\" on \"%s\".\"%s\"",
								 idxname, relname, attname)));
		}

		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		/* report the error, then clean up the failed transaction */
		MemoryContextSwitchTo(oldcxt);
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
		outcome = AUTOINDEX_BUILD_FAILED;
	}
	PG_END_TRY();

	pgstat_report_activity(STATE_IDLE, NULL);
	return outcome;
}

/*
 * Find auto-created indexes that should be dropped. An index qualifies if it
 * carries our label, is older than the grace period, and either
 *   - has not been used for the grace period, or
 *   - its table received more than AUTOINDEX_MAX_WRITES_PER_USE writes per
 *	   index scan since the index was created.
 * Returns how many candidates were copied into "cands".
 */
static int
FindIndexesToDrop(DropCandidate *cands, int max)
{
	volatile int ncands = 0;
	MemoryContext oldcxt = CurrentMemoryContext;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();

	PG_TRY();
	{
		char	   *sql;

		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());

		sql = psprintf(
			"SELECT format('%%I.%%I', n.nspname, c.relname), "
			"       CASE WHEN coalesce(s.last_idx_scan, to_timestamp(m.created_at)) "
			"                 < now() - make_interval(secs => %d) "
			"            THEN 'not used for over %d seconds' "
			"            ELSE format('%%s writes to the table but only %%s index scans', "
			"                        w.writes - m.writes0, s.idx_scan) "
			"       END "
			"FROM pg_index x "
			"JOIN pg_class c ON c.oid = x.indexrelid "
			"JOIN pg_namespace n ON n.oid = c.relnamespace "
			"JOIN pg_stat_user_indexes s ON s.indexrelid = x.indexrelid "
			"JOIN (SELECT relid, n_tup_ins + n_tup_upd + n_tup_del AS writes "
			"      FROM pg_stat_user_tables) w ON w.relid = x.indrelid "
			"CROSS JOIN LATERAL ( "
			"    SELECT substring(d FROM 'created_at=([0-9]+)')::bigint AS created_at, "
			"           substring(d FROM 'writes=([0-9]+)')::bigint AS writes0 "
			"    FROM obj_description(c.oid, 'pg_class') AS d) m "
			"WHERE c.relname LIKE 'autoidx\\_%%' "
			"  AND m.created_at IS NOT NULL "
			"  AND x.indisvalid "
			"  AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = c.oid) "
			"  AND to_timestamp(m.created_at) < now() - make_interval(secs => %d) "
			"  AND (coalesce(s.last_idx_scan, to_timestamp(m.created_at)) "
			"           < now() - make_interval(secs => %d) "
			"       OR w.writes - m.writes0 > %d * (s.idx_scan + 1)) "
			"LIMIT %d",
			AUTOINDEX_UNUSED_GRACE_S, AUTOINDEX_UNUSED_GRACE_S,
			AUTOINDEX_UNUSED_GRACE_S, AUTOINDEX_UNUSED_GRACE_S,
			AUTOINDEX_MAX_WRITES_PER_USE, max);

		if (SPI_execute(sql, true, 0) != SPI_OK_SELECT)
			elog(ERROR, "autoindex worker: could not look for unused indexes");

		/* copy the results out: SPI memory disappears at SPI_finish() */
		for (uint64 i = 0; i < SPI_processed && ncands < max; i++)
		{
			HeapTuple	tup = SPI_tuptable->vals[i];
			TupleDesc	desc = SPI_tuptable->tupdesc;
			char	   *name = SPI_getvalue(tup, desc, 1);
			char	   *why = SPI_getvalue(tup, desc, 2);	/* NULL if the value is NULL */

			if (name == NULL)
				continue;
			strlcpy(cands[ncands].qualname, name, sizeof(cands[ncands].qualname));
			strlcpy(cands[ncands].reason, why ? why : "no longer pays off",
					sizeof(cands[ncands].reason));
			ncands++;
		}

		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(oldcxt);
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
		ncands = 0;
	}
	PG_END_TRY();

	return ncands;
}

/* Drop one index, in its own transaction; errors are reported and skipped. */
static void
DropIndex(const DropCandidate *cand)
{
	MemoryContext oldcxt = CurrentMemoryContext;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();

	PG_TRY();
	{
		char	   *sql = psprintf("DROP INDEX IF EXISTS %s", cand->qualname);

		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, sql);

		if (SPI_execute(sql, false, 0) != SPI_OK_UTILITY)
			elog(ERROR, "autoindex worker: unexpected result from: %s", sql);

		SPI_finish();
		PopActiveSnapshot();
		CommitTransactionCommand();

		ereport(LOG, (errmsg("autoindex worker: dropped index %s: %s",
							 cand->qualname, cand->reason)));
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(oldcxt);
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
	}
	PG_END_TRY();

	pgstat_report_activity(STATE_IDLE, NULL);
}

/* Step 7: drop every auto-created index that no longer pays off */
static void
DropUnusedIndexes(void)
{
	DropCandidate cands[AUTOINDEX_MAX_DROPS_PER_ROUND];
	int			n = FindIndexesToDrop(cands, AUTOINDEX_MAX_DROPS_PER_ROUND);

	for (int i = 0; i < n; i++)
	{
		CHECK_FOR_INTERRUPTS();
		DropIndex(&cands[i]);
	}
}

/* The worker process starts here and runs until the server stops. */
void
AutoIndexWorkerMain(Datum main_arg)
{
	TimestampTz last_cleanup;

	/* 1. Signal handling */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	/* 2. Connect to the database, and never wait long for a lock */
	BackgroundWorkerInitializeConnection(AUTOINDEX_DATABASE, NULL, 0);
	SetConfigOption("lock_timeout", "5s", PGC_SUSET, PGC_S_OVERRIDE);

	ereport(LOG, (errmsg("autoindex worker started, connected to database \"%s\"",
						 AUTOINDEX_DATABASE)));
	last_cleanup = GetCurrentTimestamp();

	/* 3. Main loop */
	for (;;)
	{
		Oid			relid;
		AttrNumber	attno;

		/* sleep until the timeout, a signal, or postmaster death */
		(void) WaitLatch(MyLatch,
						 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 AUTOINDEX_NAPTIME_MS,
						 PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);

		/* exit here if we were asked to stop */
		CHECK_FOR_INTERRUPTS();

		/* re-read postgresql.conf if someone ran "pg_ctl reload" */
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		/* feature switched off: don't build or drop anything, just sleep again */
		if (!enable_autoindex)
			continue;

		/* 4. Build an index for every column whose savings paid for it */
		while (AutoIndexTrackerClaim(MyDatabaseId, &relid, &attno))
		{
			AutoIndexOutcome outcome;

			CHECK_FOR_INTERRUPTS();
			outcome = BuildIndex(relid, attno);
			AutoIndexTrackerFinish(MyDatabaseId, relid, attno, outcome);
		}

		/* 5. Every AUTOINDEX_CLEANUP_EVERY_S seconds, drop what no longer pays off */
		if (TimestampDifferenceExceeds(last_cleanup, GetCurrentTimestamp(),
									   AUTOINDEX_CLEANUP_EVERY_S * 1000))
		{
			DropUnusedIndexes();
			last_cleanup = GetCurrentTimestamp();
		}
	}
}