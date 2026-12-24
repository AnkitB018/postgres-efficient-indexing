/*
 * autoindex_worker.c
 *	  Background worker that creates indexes for columns the tracker marks
 *	  as ready.
 */
#include "postgres.h"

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
#include "utils/wait_event.h"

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
 * Create the index for one column, in its own transaction.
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

			pgstat_report_activity(STATE_RUNNING, sql);
			ereport(LOG, (errmsg("autoindex worker: running: %s", sql)));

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

/* The worker process starts here and runs until the server stops. */
void
AutoIndexWorkerMain(Datum main_arg)
{
	/* 1. Signal handling */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	/* 2. Connect to the database, and never wait long for a lock */
	BackgroundWorkerInitializeConnection(AUTOINDEX_DATABASE, NULL, 0);
	SetConfigOption("lock_timeout", "5s", PGC_SUSET, PGC_S_OVERRIDE);

	ereport(LOG, (errmsg("autoindex worker started, connected to database \"%s\"",
						 AUTOINDEX_DATABASE)));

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

		/* 4. Build an index for every ready column in our database */
		while (AutoIndexTrackerClaim(MyDatabaseId, AUTOINDEX_SCAN_THRESHOLD,
									 &relid, &attno))
		{
			AutoIndexOutcome outcome;

			CHECK_FOR_INTERRUPTS();
			outcome = BuildIndex(relid, attno);
			AutoIndexTrackerFinish(MyDatabaseId, relid, attno, outcome);
		}
	}
}