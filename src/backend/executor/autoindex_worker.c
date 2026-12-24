/*
 * autoindex_worker.c
 *	  Background worker that periodically checks the tracker.
 */
#include "postgres.h"

#include "executor/autoindex.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

/* Called once by the postmaster at startup: describe our worker. */
void
AutoIndexWorkerRegister(void)
{
	BackgroundWorker bgw;

	memset(&bgw, 0, sizeof(bgw));
	bgw.bgw_flags = BGWORKER_SHMEM_ACCESS;
	bgw.bgw_start_time = BgWorkerStart_RecoveryFinished;
	bgw.bgw_restart_time = 10;		/* seconds before a restart after a crash */
	snprintf(bgw.bgw_library_name, sizeof(bgw.bgw_library_name), "postgres");
	snprintf(bgw.bgw_function_name, sizeof(bgw.bgw_function_name), "AutoIndexWorkerMain");
	snprintf(bgw.bgw_name, sizeof(bgw.bgw_name), "autoindex worker");
	snprintf(bgw.bgw_type, sizeof(bgw.bgw_type), "autoindex worker");

	RegisterBackgroundWorker(&bgw);
}

/* The worker process starts here and runs until the server stops. */
void
AutoIndexWorkerMain(Datum main_arg)
{
	/* 1. Signal handling */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	ereport(LOG, (errmsg("autoindex worker started")));

	/* 2. Main loop */
	for (;;)
	{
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

		/* 3. The actual work */
		AutoIndexTrackerReport(AUTOINDEX_SCAN_THRESHOLD);
	}
}