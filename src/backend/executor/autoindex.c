/*
 * autoindex.c
 *	  Observe sequential scans and report which columns they filter on.
 */

#include "postgres.h"

#include "access/parallel.h"
#include "catalog/catalog.h"
#include "catalog/pg_class.h"
#include "executor/autoindex.h"
#include "executor/executor.h"
#include "nodes/nodeFuncs.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

void 
AutoIndexObserveSeqScan(SeqScanState *node, int eflags){
    Relation rel   = node->ss.ss_currentRelation;
    Plan     *plan = node->ss.ps.plan;
    ListCell *lc;

    //1. skip scans that should not count
    if(eflags& EXEC_FLAG_EXPLAIN_ONLY){
        return;                      // plain EXPLAIN: the scan never actually runs for index to save anything
    }
    if(IsParallelWorker()){
        return;                      // the leader already counted this scan
    }
    if (rel->rd_rel->relkind != RELKIND_RELATION || IsCatalogRelation(rel)){
		return;					    // only ordinary user tables
    }

    //2. Look at the where condition of this scan
   foreach(lc, plan->qual){
        Node	   *qual = (Node *) lfirst(lc);
		OpExpr	   *op;
		Node	   *left;
		Node	   *right;
		Var		   *var = NULL;

		if (!IsA(qual, OpExpr))
			continue;			/* not "something <op> something" */
		op = (OpExpr *) qual;
		if (list_length(op->args) != 2)
			continue;

		left = strip_implicit_coercions(linitial(op->args));
		right = strip_implicit_coercions(lsecond(op->args));

		/* 3. Accept "column <op> constant" and "constant <op> column" */
		if (IsA(left, Var) && IsA(right, Const))
			var = (Var *) left;
		else if (IsA(right, Var) && IsA(left, Const))
			var = (Var *) right;

		if (var == NULL || var->varattno <= 0)
			continue;			/* no plain column, or a system column */

		/* 4. Report it */
		elog(LOG, "autoindex: seq scan on \"%s\", filter %s %s const, "
			 "est. cost %.2f, est. rows %.0f",
			 RelationGetRelationName(rel),
			 get_attname(RelationGetRelid(rel), var->varattno, false),
			 get_opname(op->opno),
			 plan->total_cost,
			 plan->plan_rows);
   } 

}