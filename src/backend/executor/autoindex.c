/*
 * autoindex.c
 *	  Observe sequential scans and report filters that an index could help.
 */
#include "postgres.h"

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
#include "nodes/nodeFuncs.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"

#include "miscadmin.h"			/* MyDatabaseId */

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

void
AutoIndexObserveSeqScan(SeqScanState *node, int eflags)
{
	Relation	rel = node->ss.ss_currentRelation;
	Plan	   *plan = node->ss.ps.plan;
	ListCell   *lc;

	/* 1. Skip scans that should not count */
	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
		return;
	if (IsParallelWorker())
		return;
	if (rel->rd_rel->relkind != RELKIND_RELATION || IsCatalogRelation(rel))
		return;

	/* 2. Look at each WHERE condition of this scan */
	foreach(lc, plan->qual)
	{
		Node	   *qual = (Node *) lfirst(lc);
		OpExpr	   *op;
		Node	   *left;
		Node	   *right;
		Var		   *var = NULL;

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

		
		/* 5. Count it in the shared tracker, and report the new count */
		int64   count = AutoIndexTrackerRecord(MyDatabaseId, RelationGetRelid(rel), var->varattno);

		if (count < 0)
			ereport(LOG,
					(errmsg("autoindex: tracker is full, ignoring \"%s\"",
							RelationGetRelationName(rel)),
					errhidestmt(true)));
		else
			ereport(LOG,
					(errmsg("autoindex: \"%s\".\"%s\" seen in %lld seq scans",
							RelationGetRelationName(rel),
							get_attname(RelationGetRelid(rel), var->varattno, false),
							(long long) count),
					errhidestmt(true)));
	}
}