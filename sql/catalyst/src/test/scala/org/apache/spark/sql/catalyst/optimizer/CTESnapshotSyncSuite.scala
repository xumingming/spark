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

import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeMap, AttributeReference}
import org.apache.spark.sql.catalyst.expressions.{EqualTo, Exists, Expression, InSubquery}
import org.apache.spark.sql.catalyst.expressions.{GreaterThan, LessThan, ListQuery, Literal}
import org.apache.spark.sql.catalyst.expressions.ScalarSubquery
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, Filter}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project, Union, WithCTE}
import org.apache.spark.sql.types.IntegerType

class CTESnapshotSyncSuite extends PlanTest {
  private val prune = PushdownPredicatesAndPruneColumnsForCTEDef

  private def column(name: String): AttributeReference =
    AttributeReference(name, IntegerType)()

  private def assertPruneIdempotent(plan: LogicalPlan): Unit = {
    var current = plan
    var iterations = 0
    var converged = false
    while (!converged && iterations < 20) {
      val next = prune(current)
      converged = next.fastEquals(current)
      current = next
      iterations += 1
    }
    assert(converged, s"CTE rule did not converge: $current")
    assert(prune(current).fastEquals(current))
  }

  test("snapshot replay preserves current child output order") {
    val input = LocalRelation(column("a"), column("b"), column("c"))
    val ordered = Seq(input.output.last, input.output.head)
    val source = CTERelationDef(Project(ordered, input),
      originalPlanWithPredicates = Some((input, Nil)))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val plan = WithCTE(Filter(EqualTo(ref.output.head, Literal(7)), ref), Seq(source))
    val result = prune(plan).asInstanceOf[WithCTE]
    assert(result.cteDefs.head.output == ordered)
    val resultRef = result.plan.collectWithSubqueries { case r: CTERelationRef => r }.head
    assert(resultRef.output.map(_.name) == ordered.map(_.name))
    assert(result.cteDefs.head.find(_.missingInput.nonEmpty).isEmpty)
    assertPruneIdempotent(result)
  }

  test("synchronized snapshot accepts a consumer-only late predicate") {
    val source = CTERelationDef(LocalRelation(column("user_id"), column("unused"),
      column("event_key")))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val projected = Seq(ref.output.head, ref.output.last)
    val nested = CTERelationDef(Project(projected, ref))
    val consumers = Seq(5, 7).map { value =>
      val r = CTERelationRef(nested.id, true, nested.output, false).newInstance()
      Filter(EqualTo(r.output.head, Literal(value)), r)
    }
    val plan = WithCTE(Union(consumers), Seq(source, nested))
    val first = prune(plan)
    val withLatePredicate = first.transformWithSubqueries {
      case f @ Filter(_, r: CTERelationRef) if r.cteId == nested.id =>
        val fresh = r.newInstance()
        val mapping = AttributeMap(r.output.zip(fresh.output))
        val condition = f.condition.transform {
          case a: Attribute => mapping.getOrElse(a, a)
        }
        Filter(And(condition, GreaterThan(fresh.output.head, Literal(0))), fresh)
    }
    val second = prune(withLatePredicate).asInstanceOf[WithCTE]
    assert(second.cteDefs.last.child.collect {
      case f: Filter => f.condition
    }.flatMap(_.collect { case g: GreaterThan => g }).nonEmpty)
    assert(second.plan.collect {
      case f: Filter => f.condition
    }.flatMap(_.collect { case g: GreaterThan => g }).size == 2)
    assert(second.find(_.missingInput.nonEmpty).isEmpty)
    assertPruneIdempotent(second)
  }

  test("nested snapshots stay synchronized across rule-generated rebuilds") {
    def refsIn(p: LogicalPlan, id: Long): Seq[CTERelationRef] =
      p.collectWithSubqueries { case r: CTERelationRef if r.cteId == id => r }

    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val x = CTERelationDef(LocalRelation(a, b))
    val xi = CTERelationRef(x.id, true, x.output, false).newInstance()
    val i = CTERelationDef(Project(Seq(xi.output.last), xi))
    val ii = CTERelationRef(i.id, true, i.output, false).newInstance()
    val iConsumer = Filter(GreaterThan(ii.output.head, Literal(0)), ii)
    val o = CTERelationDef(WithCTE(iConsumer, Seq(i)))
    val oi = CTERelationRef(o.id, true, o.output, false).newInstance()
    val xwide = CTERelationRef(x.id, true, x.output, false).newInstance()
    val wideBranch = Project(Seq(xwide.output.head),
      Filter(GreaterThan(xwide.output.last, Literal(0)), xwide))
    val firstPlan = WithCTE(Union(Seq(wideBranch, oi)), Seq(x, o))
    val first = prune(firstPlan).asInstanceOf[WithCTE]
    val firstI = first.cteDefs(1).child.collectWithSubqueries {
      case d: CTERelationDef if d.id == i.id => d
    }.head
    assert(first.cteDefs(1).originalPlanWithPredicates.isEmpty)
    assert(firstI.originalPlanWithPredicates.isDefined)

    // A later pass drops the branch retaining b and adds a predicate at o's reference.
    val secondPlan = WithCTE(Filter(GreaterThan(oi.output.head, Literal(5)), oi), first.cteDefs)
    val second = prune(secondPlan).asInstanceOf[WithCTE]
    val liveO = second.cteDefs(1)
    val liveI = liveO.child.collectWithSubqueries {
      case d: CTERelationDef if d.id == i.id => d
    }.head
    assert(liveO.originalPlanWithPredicates.isDefined)
    assert(liveI.originalPlanWithPredicates.isDefined)
    val hiddenI = liveO.originalPlanWithPredicates.get._1.collectWithSubqueries {
      case d: CTERelationDef if d.id == i.id => d
    }.head
    assert(hiddenI.originalPlanWithPredicates.isDefined)
    val liveSaved = liveI.originalPlanWithPredicates.get._1
    val hiddenSaved = hiddenI.originalPlanWithPredicates.get._1
    assert(refsIn(liveSaved, x.id).map(_.output.map(_.name)) == Seq(Seq("b")))
    assert(refsIn(hiddenSaved, x.id).map(_.output.map(_.name)) == Seq(Seq("b")))

    // A third pass replays the outer definition and then the stale nested snapshot.
    val innerConsumer2 = Filter(And(GreaterThan(ii.output.head, Literal(0)),
      LessThan(ii.output.head, Literal(20))), ii)
    val liveOFilter = liveO.child.asInstanceOf[Filter]
    val updatedOChild = liveOFilter.copy(child = WithCTE(innerConsumer2, Seq(liveI)))
    val updatedO = liveO.copy(child = updatedOChild)
    val thirdMain = Filter(And(GreaterThan(oi.output.head, Literal(5)),
      LessThan(oi.output.head, Literal(10))), oi)
    val thirdPlan = WithCTE(thirdMain, Seq(second.cteDefs.head, updatedO))
    val third = prune(thirdPlan).asInstanceOf[WithCTE]
    val definitionOutput = third.cteDefs.head.output
    val refOutputs = refsIn(third.cteDefs(1).child, x.id).map(_.output)
    assert(refOutputs.map(_.map(_.name)).forall(_ == definitionOutput.map(_.name)))
    assertPruneIdempotent(third)
  }

  test("duplicate output positions survive pruning") {
    val a = column("a")
    val b = column("b")
    val source = CTERelationDef(LocalRelation(b, a, a, column("unused")))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val required = ref.output.take(3)
    val plan = WithCTE(Project(required, ref), Seq(source))
    val result = prune(plan).asInstanceOf[WithCTE]
    assert(result.cteDefs.head.output == Seq(b, a, a))
    assert(result.plan.children.head.output == required)
    assert(result.find(_.missingInput.nonEmpty).isEmpty)
    assertPruneIdempotent(result)
  }

  test("stored scalar, EXISTS, and IN subqueries synchronize nested snapshots") {
    Seq("scalar", "exists", "in").foreach { kind =>
      val a = column("a")
      val b = column("b")
      val outerAttr = column("outer")
      val x = CTERelationDef(LocalRelation(a, b))
      val xi = CTERelationRef(x.id, true, x.output, false).newInstance()
      val innerOriginal = Project(Seq(xi.output.last), xi)
      val inner = CTERelationDef(innerOriginal,
        originalPlanWithPredicates = Some((innerOriginal, Nil)))
      val ii = CTERelationRef(inner.id, true, inner.output, false).newInstance()
      val subqueryPlan = WithCTE(Project(Seq(ii.output.head), ii), Seq(inner))
      val predicate: Expression = kind match {
        case "scalar" => LessThan(outerAttr, ScalarSubquery(subqueryPlan))
        case "exists" => Exists(subqueryPlan)
        case _ => InSubquery(Seq(outerAttr), ListQuery(subqueryPlan))
      }
      val outer = CTERelationDef(Filter(predicate, LocalRelation(outerAttr)),
        originalPlanWithPredicates = Some((LocalRelation(outerAttr), Seq(predicate))))
      val outerRef = CTERelationRef(outer.id, true, outer.output, false).newInstance()
      val plan = WithCTE(Project(outerRef.output, outerRef), Seq(x, outer))

      val result = prune(plan).asInstanceOf[WithCTE]
      val storedPreds = result.cteDefs(1).originalPlanWithPredicates.get._2
      val subqueries = storedPreds.flatMap(_.collect { case s: SubqueryExpression => s.plan })
      assert(subqueries.size == 1)
      val storedInner = subqueries.head.collectWithSubqueries {
        case d: CTERelationDef if d.id == inner.id => d
      }.head
      val saved = storedInner.originalPlanWithPredicates.get._1
      val savedRefs = saved.collectWithSubqueries {
        case r: CTERelationRef if r.cteId == x.id => r
      }
      assert(savedRefs.map(_.output.map(_.name)) == Seq(Seq("b")))
      assert(result.collectWithSubqueries { case p => p }.forall(_.missingInput.isEmpty))
      assertPruneIdempotent(result)
    }
  }

  test("replay rejects an unknown saved CTE reference without losing the consumer filter") {
    val a = column("a")
    val unknown = CTERelationRef(Long.MaxValue, true, Seq(a), false)
    val original = Project(Seq(a), unknown)
    val source = CTERelationDef(LocalRelation(a),
      originalPlanWithPredicates = Some((original, Nil)))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val plan = WithCTE(Filter(EqualTo(ref.output.head, Literal(1)), ref), Seq(source))

    val result = prune(plan)
    assert(result.fastEquals(plan))
    val savedPreds = result.asInstanceOf[WithCTE].cteDefs.head.originalPlanWithPredicates.get._2
    assert(savedPreds.isEmpty)
    assertPruneIdempotent(result)
  }

  test("replay fallback retains old predicates and retries after snapshot repair") {
    val original = LocalRelation(column("old"))
    val current = LocalRelation(column("fresh"))
    val source = CTERelationDef(current, originalPlanWithPredicates = Some((original, Nil)))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val consumer = Filter(EqualTo(ref.output.head, Literal(1)), ref)
    val plan = WithCTE(consumer, Seq(source))

    val rejected = prune(plan)
    assert(rejected.fastEquals(plan))
    val rejectedDef = rejected.asInstanceOf[WithCTE].cteDefs.head
    assert(rejectedDef.originalPlanWithPredicates.get._2.isEmpty)

    val repaired = rejectedDef.copy(originalPlanWithPredicates = Some((current, Nil)))
    val retried = prune(WithCTE(consumer, Seq(repaired))).asInstanceOf[WithCTE]
    assert(retried.cteDefs.head.child.isInstanceOf[Filter])
    assert(retried.plan.fastEquals(consumer))
    assertPruneIdempotent(rejected)
    assertPruneIdempotent(retried)
  }

  test("replay rejects same-width reversed and ambiguous saved references") {
    Seq(false, true).foreach { duplicateNames =>
      val a = column("a")
      val b = column(if (duplicateNames) "a" else "b")
      val target = CTERelationDef(LocalRelation(a, b))
      val reversed = CTERelationRef(target.id, true, Seq(b, a), false)
      val original = Project(Seq(b, a), reversed)
      val source = CTERelationDef(LocalRelation(b, a),
        originalPlanWithPredicates = Some((original, Nil)))
      val sourceRef = CTERelationRef(source.id, true, source.output, false).newInstance()
      val filtered = Filter(GreaterThan(sourceRef.output.head, Literal(0)), sourceRef)
      val targetRef = CTERelationRef(target.id, true, target.output, false).newInstance()
      val allTargetColumns = Project(targetRef.output, targetRef)
      val plan = WithCTE(Union(Seq(filtered, allTargetColumns)), Seq(target, source))

      val result = prune(plan)
      assert(result.fastEquals(plan))
      assertPruneIdempotent(result)
    }
  }

  test("replay rejects a self-contained local CTE scope absent from the live map") {
    val a = column("a")
    val local = CTERelationDef(LocalRelation(a))
    val localRef = CTERelationRef(local.id, true, local.output, false).newInstance()
    val original = WithCTE(Project(localRef.output, localRef), Seq(local))
    val source = CTERelationDef(LocalRelation(localRef.output.head),
      originalPlanWithPredicates = Some((original, Nil)))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val plan = WithCTE(Filter(GreaterThan(ref.output.head, Literal(0)), ref), Seq(source))

    val result = prune(plan)
    assert(result.fastEquals(plan))
    assertPruneIdempotent(result)
  }

  test("an invalid nested snapshot rejects the containing replay atomically") {
    val a = column("a")
    val unknown = CTERelationRef(Long.MaxValue, true, Seq(a), false)
    val innerOriginal = Project(Seq(a), unknown)
    val inner = CTERelationDef(LocalRelation(a),
      originalPlanWithPredicates = Some((innerOriginal, Nil)))
    val innerRef = CTERelationRef(inner.id, true, inner.output, false).newInstance()
    val outerOriginal = WithCTE(Project(innerRef.output, innerRef), Seq(inner))
    val outer = CTERelationDef(LocalRelation(innerRef.output.head),
      originalPlanWithPredicates = Some((outerOriginal, Nil)))
    val outerRef = CTERelationRef(outer.id, true, outer.output, false).newInstance()
    val plan = WithCTE(Filter(GreaterThan(outerRef.output.head, Literal(0)), outerRef), Seq(outer))

    val result = prune(plan)
    assert(result.fastEquals(plan))
    assertPruneIdempotent(result)
  }

  test("a sibling local definition does not validate a dangling saved reference") {
    val a = column("a")
    val local = CTERelationDef(LocalRelation(a))
    val localRef = CTERelationRef(local.id, true, local.output, false).newInstance()
    val validScope = WithCTE(Project(localRef.output, localRef), Seq(local))
    val dangling = CTERelationRef(local.id, true, localRef.output, false)
    val original = Union(Seq(Project(dangling.output, dangling), validScope))
    val source = CTERelationDef(LocalRelation(localRef.output.head),
      originalPlanWithPredicates = Some((original, Nil)))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val plan = WithCTE(Filter(GreaterThan(ref.output.head, Literal(0)), ref), Seq(source))

    val result = prune(plan)
    assert(result.fastEquals(plan))
    assertPruneIdempotent(result)
  }

  test("a wider saved definition is validated at its retained output") {
    val a = column("a")
    val b = column("b")
    val oldInner = CTERelationDef(LocalRelation(a, b))
    val oldRef = CTERelationRef(oldInner.id, true, Seq(b), false)
    val outerOriginal = WithCTE(Project(Seq(b), oldRef), Seq(oldInner))
    val currentInner = oldInner.copy(child = Project(Seq(b), LocalRelation(a, b)))
    val currentRef = CTERelationRef(currentInner.id, true, Seq(b), false)
    val outerCurrent = WithCTE(Project(Seq(b), currentRef), Seq(currentInner))
    val outer = CTERelationDef(outerCurrent,
      originalPlanWithPredicates = Some((outerOriginal, Nil)))
    val outerRef = CTERelationRef(outer.id, true, outer.output, false).newInstance()
    val plan = WithCTE(Filter(GreaterThan(outerRef.output.head, Literal(0)), outerRef), Seq(outer))

    val result = prune(plan).asInstanceOf[WithCTE]
    assert(result.cteDefs.head.child.isInstanceOf[Filter])
    val replayedInner = result.cteDefs.head.collectWithSubqueries {
      case d: CTERelationDef if d.id == oldInner.id => d
    }.head
    assert(replayedInner.output == Seq(b))
    assert(result.collectWithSubqueries { case p => p }.forall(_.missingInput.isEmpty))
    assertPruneIdempotent(result)
  }

  test("a later sibling definition does not validate a forward saved reference") {
    val a = column("a")
    val later = CTERelationDef(LocalRelation(a))
    val forward = CTERelationRef(later.id, true, Seq(a), false)
    val earlier = CTERelationDef(Project(Seq(a), forward))
    val earlierRef = CTERelationRef(earlier.id, true, Seq(a), false)
    val original = WithCTE(Project(Seq(a), earlierRef), Seq(earlier, later))
    val source = CTERelationDef(LocalRelation(a),
      originalPlanWithPredicates = Some((original, Nil)))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val plan = WithCTE(Filter(GreaterThan(ref.output.head, Literal(0)), ref), Seq(source))

    val result = prune(plan)
    assert(result.fastEquals(plan))
    assertPruneIdempotent(result)
  }

  test("replay rejects nested snapshots requiring ancestor-local definitions") {
    val a = column("a")
    val local = CTERelationDef(LocalRelation(a))
    val localRef = CTERelationRef(local.id, true, local.output, false).newInstance()
    val nestedOriginal = Project(localRef.output, localRef)
    val nested = CTERelationDef(LocalRelation(localRef.output.head),
      originalPlanWithPredicates = Some((nestedOriginal, Nil)))
    val nestedRef = CTERelationRef(nested.id, true, nested.output, false).newInstance()
    val original = WithCTE(Project(nestedRef.output, nestedRef), Seq(local, nested))
    val source = CTERelationDef(LocalRelation(nestedRef.output.head),
      originalPlanWithPredicates = Some((original, Nil)))
    val ref = CTERelationRef(source.id, true, source.output, false).newInstance()
    val plan = WithCTE(Filter(GreaterThan(ref.output.head, Literal(0)), ref), Seq(source))

    val result = prune(plan)
    assert(result.fastEquals(plan))
    assertPruneIdempotent(result)
  }

  test("current duplicate-name references retain late predicate pushdown") {
    val n1 = column("n")
    val n2 = column("n")
    val c = column("c")
    val unused = column("unused")
    val target = CTERelationDef(LocalRelation(n1, n2, c, unused))
    val targetRef = CTERelationRef(target.id, true, target.output, false).newInstance()
    val current = Project(targetRef.output.take(3), targetRef)
    val outer = CTERelationDef(current)
    val outerRef = CTERelationRef(outer.id, true, outer.output, false).newInstance()
    val plan = WithCTE(Filter(GreaterThan(outerRef.output.last, Literal(0)), outerRef),
      Seq(target, outer))

    val result = prune(plan).asInstanceOf[WithCTE]
    assert(result.cteDefs.last.child.isInstanceOf[Filter])
    assert(result.collectWithSubqueries { case p => p }.forall(_.missingInput.isEmpty))
    assertPruneIdempotent(result)

    val withLatePredicate = result.transformWithSubqueries {
      case f @ Filter(_, r: CTERelationRef) if r.cteId == outer.id =>
        Filter(And(f.condition, LessThan(r.output.last, Literal(10))), r)
    }
    val replayed = prune(withLatePredicate).asInstanceOf[WithCTE]
    val definitionPredicates = replayed.cteDefs.last.child.collect {
      case f: Filter => f.condition
    }
    assert(definitionPredicates.flatMap(_.collect { case p: LessThan => p }).nonEmpty)
    assertPruneIdempotent(replayed)
  }
}
