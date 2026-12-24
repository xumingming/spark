/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeMap, AttributeSet}
import org.apache.spark.sql.catalyst.expressions.{Expression, ExprId, Literal, Or, SubqueryExpression}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.CTE
import org.apache.spark.sql.internal.SQLConf

/**
 * Infer predicates and column pruning for [[CTERelationDef]] from its reference points, and push
 * the disjunctive predicates as well as the union of attributes down the CTE plan.
 */
object PushdownPredicatesAndPruneColumnsForCTEDef extends Rule[LogicalPlan] {

  // CTE_id - (CTE_definition, precedence, predicates_to_push_down, attributes_to_prune)
  private type CTEMap = mutable.HashMap[Long, (CTERelationDef, Int, Seq[Expression], AttributeSet)]

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.isInstanceOf[Subquery] && plan.containsPattern(CTE)) {
      val cteMap = new CTEMap
      gatherPredicatesAndAttributes(plan, cteMap)
      pushdownPredicatesAndAttributes(plan, cteMap)
    } else {
      plan
    }
  }

  private def restoreCTEDefAttrs(
      input: Seq[Expression],
      mapping: Map[Attribute, Expression]): Seq[Expression] = {
    input.map(e => e.transform {
      case a: Attribute => mapping.getOrElse(a, a)
    })
  }

  /**
   * Gather all the predicates and referenced attributes on different points of CTE references
   * using pattern `PhysicalOperation` and combine those predicates and attributes that belong
   * to the same CTE definition. `PhysicalOperation` still returns a single filter even when it
   * is non-deterministic, so such predicates are excluded below.
   * For the same CTE definition, if any of its references does not have pushable predicates, the
   * combined predicate will be a TRUE literal, which means there will be no predicate push-down
   * for that definition at all, including for its other references.
   */
  private def gatherPredicatesAndAttributes(plan: LogicalPlan, cteMap: CTEMap): Unit = {
    plan match {
      case WithCTE(child, cteDefs) =>
        cteDefs.zipWithIndex.foreach { case (cteDef, precedence) =>
          gatherPredicatesAndAttributes(cteDef.child, cteMap)
          // Seed retained attributes with the forced-partitioning keys (if any) so column pruning
          // never drops a partition key the pinned repartition depends on, even when no reference
          // projects it. Only a pin that `ReplaceCTERefWithRepartition` honors, on a
          // `forceSkipInline` definition with CTE reuse enabled, keeps its keys: an ignored pin
          // must leave the plan as it is without the pin.
          val forcedAttrs = cteDef.forcePartitioning match {
            case Some(h: HashPartitioning) if cteDef.forceSkipInline &&
                conf.getConf(SQLConf.REPLACE_CTE_REF_WITH_CTE_REUSE) =>
              AttributeSet(h.expressions.flatMap(_.references))
            case _ => AttributeSet.empty
          }
          cteMap.put(cteDef.id, (cteDef, precedence, Seq.empty, forcedAttrs))
        }
        gatherPredicatesAndAttributes(child, cteMap)

      case PhysicalOperation(projects, predicates, ref: CTERelationRef) =>
        val (cteDef, precedence, preds, attrs) = cteMap(ref.cteId)
        val attrMapping = AttributeMap(ref.output.zip(cteDef.output))
        val newPredicates = if (isTruePredicate(preds)) {
          preds
        } else {
          // Only push down deterministic predicates that do not contain forward CTE references.
          // A reference keeps its own predicates, so a non-deterministic one pushed into the
          // shared definition as well would be evaluated a second time.
          val deterministicPredicates = predicates.filter(_.deterministic)
          val filteredPredicates = restoreCTEDefAttrs(deterministicPredicates.filter(_.find {
            case s: SubqueryExpression => s.plan.find {
              case r: CTERelationRef =>
                // If the ref's ID does not exist in the map or if ref's corresponding precedence
                // is bigger than that of the current CTE we are pushing predicates for, it
                // indicates a forward reference and we should exclude this predicate.
                !cteMap.contains(r.cteId) || cteMap(r.cteId)._2 >= precedence
              case _ => false
            }.nonEmpty
            case _ => false
          }.isEmpty), attrMapping).filter(_.references.forall(cteDef.outputSet.contains))
          if (filteredPredicates.isEmpty) {
            Seq(Literal.TrueLiteral)
          } else {
            preds :+ filteredPredicates.reduce(And)
          }
        }
        val newAttributes = attrs ++
          AttributeSet(restoreCTEDefAttrs(projects.flatMap(_.references), attrMapping)) ++
          AttributeSet(restoreCTEDefAttrs(predicates.flatMap(_.references), attrMapping))

        cteMap.update(ref.cteId, (cteDef, precedence, newPredicates, newAttributes))
        plan.subqueriesAll.foreach(s => gatherPredicatesAndAttributes(s, cteMap))

      case _ =>
        plan.children.foreach(c => gatherPredicatesAndAttributes(c, cteMap))
        plan.subqueries.foreach(s => gatherPredicatesAndAttributes(s, cteMap))
    }
  }

  /**
   * Push down the combined predicate and attribute references to each CTE definition plan.
   *
   * In order to guarantee idempotency, we keep the predicates (if any) being pushed down by the
   * last iteration of this rule in a temporary field of `CTERelationDef`, so that on the current
   * iteration, we only push down predicates for a CTE def if there exists any new predicate that
   * has not been pushed before. Also, since part of a new predicate might overlap with some
   * existing predicate and it can be hard to extract only the non-overlapping part, we also keep
   * the original CTE definition plan without any predicate push-down in that temporary field so
   * that when we do a new predicate push-down, we can construct a new plan with all latest
   * predicates over the original plan without having to figure out the exact predicate difference.
   */
  private def pushdownPredicatesAndAttributes(
      plan: LogicalPlan,
      cteMap: CTEMap): LogicalPlan = {
    def retainedOutput(cteDef: CTERelationDef, attrs: AttributeSet): Seq[Attribute] = {
      if (needsPruning(cteDef.child, attrs)) {
        cteDef.output.filter(attrs.contains)
      } else {
        cteDef.output
      }
    }

    // Match positions instead of looking attributes up in a sorted AttributeSet. This preserves
    // current order and duplicate positions, and makes an already narrow ref a no-op.
    val pruneRefs: PartialFunction[LogicalPlan, LogicalPlan] = {
      case cteRef @ CTERelationRef(cteId, _, output, _, _, _, _, _)
          if cteMap.contains(cteId) =>
        val (cteDef, _, _, newAttrSet) = cteMap(cteId)
        if (output.size == cteDef.output.size && needsPruning(cteDef.child, newAttrSet)) {
          val newOutput = output.zip(cteDef.output).collect {
            case (refAttr, defAttr) if newAttrSet.contains(defAttr) => refAttr
          }
          cteRef.copy(output = newOutput)
        } else {
          cteRef
        }
    }

    type TrustedRef = (Long, Seq[ExprId])
    val emptyTrustedRefs = java.util.Set.of[TrustedRef]()
    def trustedRefKey(r: CTERelationRef): TrustedRef = (r.cteId, r.output.map(_.exprId))
    def trustedCurrentRefs(currentChild: LogicalPlan): java.util.Set[TrustedRef] = {
      val refs = new java.util.HashSet[TrustedRef]()
      currentChild.collectWithSubqueries { case r: CTERelationRef => r }
        .foreach(r => refs.add(trustedRefKey(r)))
      refs
    }

    val syncCache = new java.util.IdentityHashMap[LogicalPlan, LogicalPlan]()
    val liveValidCache = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    val currentValidCache = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    val savedValidCache = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()

    def syncSavedPredicate(predicate: Expression): Expression = predicate.transform {
      case s: SubqueryExpression => s.withNewPlan(syncSavedPlan(s.plan))
    }

    // Bottom-up is important: a definition's saved child is pruned before its own snapshot is
    // visited. Memoize every node, since a child and an identical saved plan can share the result.
    def syncSavedPlan(saved: LogicalPlan): LogicalPlan = {
      val cached = syncCache.get(saved)
      if (cached != null) {
        cached
      } else {
        val syncedChildren = saved.mapChildren(syncSavedPlan)
        val syncedSubqueries = syncedChildren.transformExpressions {
          case s: SubqueryExpression => s.withNewPlan(syncSavedPlan(s.plan))
        }
        val pruned = pruneRefs.applyOrElse(syncedSubqueries, identity[LogicalPlan])
        val synced = pruned match {
          case d @ CTERelationDef(_, _, Some((p, ps)), _, _, _, _, _) =>
            d.copy(originalPlanWithPredicates =
              Some((syncSavedPlan(p), ps.map(syncSavedPredicate))))
          case other => other
        }
        syncCache.put(saved, synced)
        synced
      }
    }

    def outputSignature(output: Seq[Attribute]) = output.map(a => (a.name, a.dataType))

    def samePositions(left: Seq[Attribute], right: Seq[Attribute]): Boolean = {
      outputSignature(left) == outputSignature(right)
    }

    def unambiguous(output: Seq[Attribute]): Boolean = {
      outputSignature(output).distinct.size == output.size
    }

    def validPredicate(predicate: Expression): Boolean = {
      predicate.collect { case s: SubqueryExpression => s.plan }.forall(validSavedPlan(_))
    }

    def validSavedPlan(saved: LogicalPlan): Boolean = {
      validPlan(saved, includeSnapshots = true, allowAmbiguous = true, emptyTrustedRefs)
    }

    def validLivePlan(
        candidate: LogicalPlan,
        allowAmbiguous: Boolean,
        trustedRefs: java.util.Set[TrustedRef]): Boolean = {
      validPlan(candidate, includeSnapshots = false, allowAmbiguous, trustedRefs)
    }

    // Validate nodes and subqueries once instead of rescanning every snapshot's descendants.
    // Trusted reference sets are not identity-cached because they are specific to one replay.
    def validPlan(
        candidate: LogicalPlan,
        includeSnapshots: Boolean,
        allowAmbiguous: Boolean,
        trustedRefs: java.util.Set[TrustedRef]): Boolean = {
      val cache = if (trustedRefs.isEmpty) {
        if (includeSnapshots) {
          savedValidCache
        } else if (allowAmbiguous) {
          currentValidCache
        } else {
          liveValidCache
        }
      } else {
        null
      }
      val cached = if (cache == null) null else cache.get(candidate)
      if (cached != null) {
        return cached.booleanValue()
      }

      val ownNodeValid = candidate match {
        case d: CTERelationDef if cteMap.contains(d.id) =>
          val (liveDef, _, _, attrs) = cteMap(d.id)
          samePositions(retainedOutput(d, attrs), retainedOutput(liveDef, attrs))
        case _: CTERelationDef =>
          false
        case r: CTERelationRef if cteMap.contains(r.cteId) =>
          val (cteDef, _, _, attrs) = cteMap(r.cteId)
          val expected = retainedOutput(cteDef, attrs)
          val trusted = includeSnapshots || allowAmbiguous ||
            trustedRefs.contains(trustedRefKey(r))
          samePositions(r.output, expected) && (trusted || unambiguous(expected))
        case _: CTERelationRef =>
          false
        case _ => true
      }
      val childrenValid = candidate.children.forall { c =>
        validPlan(c, includeSnapshots, allowAmbiguous, trustedRefs)
      }
      val subqueriesValid = candidate.subqueries.forall { s =>
        validPlan(s, includeSnapshots, allowAmbiguous, trustedRefs)
      }
      lazy val snapshotsValid = candidate match {
        case d: CTERelationDef =>
          d.originalPlanWithPredicates.forall { case (p, ps) =>
            validSavedPlan(p) && ps.forall(validPredicate)
          }
        case _ => true
      }
      val valid = ownNodeValid && candidate.missingInput.isEmpty && candidate.resolved &&
        childrenValid && subqueriesValid && (!includeSnapshots || snapshotsValid)
      if (cache != null) cache.put(candidate, valid)
      valid
    }

    def syncSnapshot(
        p: LogicalPlan,
        ps: Seq[Expression]): Option[(LogicalPlan, Seq[Expression])] = {
      val synced = (syncSavedPlan(p), ps.map(syncSavedPredicate))
      if (validSavedPlan(synced._1) && synced._2.forall(validPredicate)) {
        Some(synced)
      } else {
        None
      }
    }

    // The boolean is false if any snapshot cannot be synchronized. A replay dry run rejects the
    // complete candidate in that case; the real post-pass retains only the affected old snapshots.
    def syncSnapshotsInPlan(candidate: LogicalPlan): (LogicalPlan, Boolean) = {
      var valid = true
      val subqueries = candidate.transformExpressions {
        case s: SubqueryExpression =>
          val (synced, subqueryValid) = syncSnapshotsInPlan(s.plan)
          valid = valid && subqueryValid
          s.withNewPlan(synced)
      }
      val children = subqueries.mapChildren { child =>
        val (synced, childValid) = syncSnapshotsInPlan(child)
        valid = valid && childValid
        synced
      }
      val result = children match {
        case d @ CTERelationDef(_, _, Some((p, ps)), _, _, _, _, _) =>
          syncSnapshot(p, ps) match {
            case Some(snapshot) => d.copy(originalPlanWithPredicates = Some(snapshot))
            case None =>
              valid = false
              d
          }
        case other => other
      }
      (result, valid)
    }

    def replayCandidate(
        originalPlan: LogicalPlan,
        currentChild: LogicalPlan,
        output: Seq[Attribute],
        newCombinedPred: Expression): Option[LogicalPlan] = {
      if (!output.forall(originalPlan.outputSet.contains)) {
        None
      } else {
        val aligned = if (originalPlan.output == output) {
          originalPlan
        } else {
          Project(output, originalPlan)
        }
        val candidate = Filter(newCombinedPred, aligned)
        val afterPrune = candidate.transformWithSubqueries(pruneRefs)
        val allowAmbiguous = originalPlan eq currentChild
        val trustedRefs = if (allowAmbiguous) {
          emptyTrustedRefs
        } else {
          trustedCurrentRefs(currentChild)
        }
        val liveValid = validLivePlan(afterPrune, allowAmbiguous, trustedRefs)
        if (liveValid && syncSnapshotsInPlan(afterPrune)._2) {
          Some(candidate)
        } else {
          None
        }
      }
    }

    def pushDef(cteDef: CTERelationDef): LogicalPlan = cteDef match {
      case CTERelationDef(child, id, originalPlanWithPredicates, _, _, _, _, _)
          if cteMap.contains(id) =>
        val (_, _, newPreds, newAttrSet) = cteMap(id)
        val originalPlan = originalPlanWithPredicates.map(_._1).getOrElse(child)
        val preds = originalPlanWithPredicates.map(_._2).getOrElse(Seq.empty)
        val output = retainedOutput(cteDef, newAttrSet)
        val hasNewPreds = !isTruePredicate(newPreds) &&
          newPreds.exists(newPred => !preds.exists(_.semanticEquals(newPred)))
        val replay = if (hasNewPreds) {
          replayCandidate(originalPlan, child, output, newPreds.reduce(Or))
        } else {
          None
        }
        if (replay.nonEmpty) {
          cteDef.copy(child = replay.get,
            originalPlanWithPredicates = Some((originalPlan, newPreds)))
        } else if (output.size < child.output.size) {
          // Keep the old predicates on fallback so a later pass can retry the replay.
          cteDef.copy(child = Project(output, child),
            originalPlanWithPredicates = Some((originalPlan, preds)))
        } else {
          cteDef
        }
      case _ => cteDef
    }

    val pushed = plan.transformWithSubqueries {
      case d: CTERelationDef => pushDef(d)
      case r: CTERelationRef => pruneRefs.applyOrElse(r, identity[LogicalPlan])
    }
    syncSnapshotsInPlan(pushed)._1
  }

  private def isTruePredicate(predicates: Seq[Expression]): Boolean = {
    predicates.length == 1 && predicates.head == Literal.TrueLiteral
  }

  private def needsPruning(sourcePlan: LogicalPlan, attributeSet: AttributeSet): Boolean = {
    attributeSet.size < sourcePlan.outputSet.size && attributeSet.subsetOf(sourcePlan.outputSet)
  }
}

/**
 * Clean up temporary info from [[CTERelationDef]] nodes. This rule should be called after all
 * iterations of [[PushdownPredicatesAndPruneColumnsForCTEDef]] are done.
 */
object CleanUpTempCTEInfo extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan =
    plan.transformWithPruning(_.containsPattern(CTE)) {
      case cteDef @ CTERelationDef(_, _, Some(_), _, _, _, _, _) =>
        cteDef.copy(originalPlanWithPredicates = None)
    }
}
