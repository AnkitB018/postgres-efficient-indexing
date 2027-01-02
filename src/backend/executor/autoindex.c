/*
 * autoindex.c
 *	  Observe sequential scans, estimate how much an index would save, and
 *	  report that to the tracker. The seq scan's cost and row estimate come
 *	  straight from the planner; only the index's cost is estimated here.
 */
#include "postgres.h"

#include <math.h>

#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/stratnum.h"
#include "catalog/catalog.h"
#include "catalog/pg_am.h"
#include "catalog/pg_class.h"
#include "catalog/pg_index.h"
#include "commands/defrem.h"
#include "executor/autoindex.h"
#include "executor/executor.h"
#include "miscadmin.h"			/* MyDatabaseId */
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"	/* seq_page_cost, random_page_cost, ... */
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"

/* Setting "enable_autoindex": on = normal, off = behave like stock PostgreSQL */
bool		enable_autoindex = true;

/* Is this node a value we compare against: a constant or a $n parameter? */
static bool
IsValueNode(Node *node)
{
	if (IsA(node, Const))
		return true;
	if (IsA(node, Param) && ((Param *) node)->paramkind == PARAM_EXTERN)
		return true;
	return false;
}

/* Is "opno" the B-tree equality operator for a column of type "coltype"? */
static bool
IsBtreeEquality(Oid opno, Oid coltype)
{
	Oid			opclass = GetDefaultOpClass(coltype, BTREE_AM_OID);

	if (!OidIsValid(opclass))
		return false;			/* this type can't have a B-tree index */

	return get_op_opfamily_strategy(opno, get_opclass_family(opclass))
		== BTEqualStrategyNumber;
}

/* Does a usable index already start with this column? */
static bool
ColumnHasIndex(Relation rel, AttrNumber attno)
{
	List	   *indexes = RelationGetIndexList(rel);
	ListCell   *lc;
	bool		found = false;

	foreach(lc, indexes)
	{
		Oid			indexoid = lfirst_oid(lc);
		HeapTuple	tup;
		Form_pg_index idx;

		tup = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(indexoid));
		if (!HeapTupleIsValid(tup))
			continue;
		idx = (Form_pg_index) GETSTRUCT(tup);

		if (idx->indisvalid &&
			idx->indkey.values[0] == attno &&
			heap_attisnull(tup, Anum_pg_index_indpred, NULL))
			found = true;		/* valid, leading column, not partial */

		ReleaseSysCache(tup);
		if (found)
			break;
	}

	list_free(indexes);
	return found;
}

/*
 * Planner-style cost of finding the matching rows through a B-tree index
 * (modelled as a bitmap index scan + bitmap heap scan).
 */
static double
IndexScanCost(double ntuples, double npages, double sel)
{
	double		rows = sel * ntuples;
	double		height = (ntuples > 1) ? ceil(log(ntuples) / log(AUTOINDEX_BTREE_FANOUT)) : 1;
	double		index_pages = ceil(ntuples / AUTOINDEX_BTREE_FANOUT);
	double		heap_pages;
	double		cost_per_page;
	double		index_part;
	double		heap_part;

	/* walk down the tree, then read the matching index entries */
	index_part = random_page_cost * (height + ceil(sel * index_pages)) +
		rows * (cpu_index_tuple_cost + cpu_operator_cost);

	/* table pages that contain at least one match, if matches are spread out */
	heap_pages = npages * (1.0 - exp(-rows / npages));
	if (heap_pages < 1)
		heap_pages = 1;

	/* few pages: random reads (expensive); most pages: nearly sequential */
	cost_per_page = random_page_cost -
		(random_page_cost - seq_page_cost) * sqrt(heap_pages / npages);
	heap_part = heap_pages * cost_per_page +
		rows * (cpu_tuple_cost + cpu_operator_cost);

	return index_part + heap_part;
}

/* Rough cost of CREATE INDEX: read the table, sort the column, write the index */
static double
BuildIndexCost(double ntuples, double npages)
{
	return npages * seq_page_cost +
		2.0 * cpu_operator_cost * ntuples * log2(Max(ntuples, 2)) +
		ceil(ntuples / AUTOINDEX_BTREE_FANOUT) * seq_page_cost;
}

void
AutoIndexObserveSeqScan(SeqScanState *node, int eflags)
{
	Relation	rel = node->ss.ss_currentRelation;
	Plan	   *plan = node->ss.ps.plan;
	ListCell   *lc;

	/* 0. Feature switched off: do nothing at all */
	if (!enable_autoindex)
		return;

	/* 1. Skip scans that should not count */
	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
		return;
	if (IsParallelWorker())
		return;
	if (rel->rd_rel->relkind != RELKIND_RELATION || IsCatalogRelation(rel))
		return;
	if (plan->parallel_aware)
	{
		/* a parallel scan's cost and rows are per worker: not handled yet */
		if (plan->qual != NIL)
			ereport(LOG,
					(errmsg("autoindex: \"%s\" skipped: parallel scan (estimates are per worker)",
							RelationGetRelationName(rel)),
					 errhidestmt(true)));
		return;
	}

	/* 2. Look at each WHERE condition of this scan */
	foreach(lc, plan->qual)
	{
		Node	   *qual = (Node *) lfirst(lc);
		OpExpr	   *op;
		Node	   *left;
		Node	   *right;
		Var		   *var = NULL;
		char	   *relname = RelationGetRelationName(rel);
		char	   *colname;
		double		ntuples = rel->rd_rel->reltuples;
		double		npages = rel->rd_rel->relpages;
		double		sel,
					savings,
					build_cost,
					total;
		int64		nscans;

		if (!IsA(qual, OpExpr))
			continue;
		op = (OpExpr *) qual;
		if (list_length(op->args) != 2)
			continue;

		left = strip_implicit_coercions(linitial(op->args));
		right = strip_implicit_coercions(lsecond(op->args));

		/* 3. "column <op> value" or "value <op> column" */
		if (IsA(left, Var) && IsValueNode(right))
			var = (Var *) left;
		else if (IsA(right, Var) && IsValueNode(left))
			var = (Var *) right;

		if (var == NULL || var->varattno <= 0)
			continue;

		/* 4. Only equality a B-tree can serve, on a column with no index */
		if (!IsBtreeEquality(op->opno, var->vartype))
			continue;
		if (ColumnHasIndex(rel, var->varattno))
			continue;

		colname = get_attname(RelationGetRelid(rel), var->varattno, false);

		/* 5. Is an index worth it here at all? (statistics, size, selectivity) */
		if (ntuples < 0 || npages <= 0)
		{
			ereport(LOG,
					(errmsg("autoindex: \"%s\".\"%s\" skipped: table has no statistics yet (run ANALYZE)",
							relname, colname),
					 errhidestmt(true)));
			continue;
		}
		if (ntuples < AUTOINDEX_MIN_ROWS)
		{
			ereport(LOG,
					(errmsg("autoindex: \"%s\".\"%s\" skipped: table too small (%.0f rows)",
							relname, colname, ntuples),
					 errhidestmt(true)));
			continue;
		}

		/* the planner's own estimate: rows this scan returns / rows in table */
		sel = Min(1.0, plan->plan_rows / ntuples);
		if (sel > AUTOINDEX_MAX_SELECTIVITY)
		{
			ereport(LOG,
					(errmsg("autoindex: \"%s\".\"%s\" skipped: filter matches %.1f%% of rows",
							relname, colname, sel * 100.0),
					 errhidestmt(true)));
			continue;
		}

		/* 6. Cost model: what would an index have saved on this scan? */
		savings = plan->total_cost - IndexScanCost(ntuples, npages, sel);
		if (savings <= 0)
		{
			ereport(LOG,
					(errmsg("autoindex: \"%s\".\"%s\" skipped: an index would not be cheaper",
							relname, colname),
					 errhidestmt(true)));
			continue;
		}
		build_cost = BuildIndexCost(ntuples, npages);

		/* 7. Add it to the shared tracker */
		total = AutoIndexTrackerRecord(MyDatabaseId, RelationGetRelid(rel),
									   var->varattno, savings, build_cost, &nscans);
		if (total < 0)
			ereport(LOG,
					(errmsg("autoindex: tracker is full, ignoring \"%s\"", relname),
					 errhidestmt(true)));
		else
			ereport(LOG,
					(errmsg("autoindex: \"%s\".\"%s\": matches %.2f%% of rows, index would save %.0f; "
							"total %.0f of %.0f needed (%lld scans)",
							relname, colname, sel * 100.0, savings,
							total, build_cost, (long long) nscans),
					 errhidestmt(true)));
	}
}