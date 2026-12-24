// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

import '../driver/driver_remote_connection.dart';
import '../structure/graph.dart';
import 'gremlin_lang.dart';
import 'graph_traversal.dart';
import 'traversal.dart' show P;
import 'traversal_strategy.dart';

const Object _anonUnspecified = Object();

class AnonymousTraversalSource {
  const AnonymousTraversalSource._();

  static AnonymousTraversalSource traversal() =>
      const AnonymousTraversalSource._();

  /// A source that sends its traversals over [connection]. A
  /// [DriverRemoteConnection]'s `pdtRegistry` also renders the values of its
  /// registered types in the traversals' Gremlin.
  GraphTraversalSource with_(dynamic connection) {
    final strategies = TraversalStrategies();
    strategies.addStrategy(RemoteStrategy(connection));
    return GraphTraversalSource(
      Graph(),
      strategies,
      GremlinLang.withPdtRegistry(
        connection is DriverRemoteConnection
            ? connection.options.pdtRegistry
            : null,
      ),
      connection is TransactionCapableRemoteConnectionBase ? connection : null,
      connection is DriverRemoteConnection
          ? connection.options.traversalSource
          : null,
    );
  }
}

// Top-level factory function matching other drivers' `traversal()` call.
AnonymousTraversalSource traversal() => AnonymousTraversalSource.traversal();

// ---------------------------------------------------------------------------
// __ — anonymous traversal spawner.
// Equivalent to Java's __ class and Python's __ module.
// Method names mirror DartTranslateVisitor's processGremlinSymbol output so
// that generated gremlin.dart code compiles without changes.
// ---------------------------------------------------------------------------

class Anon {
  Anon._();

  static GraphTraversal _a() => GraphTraversal(null, null, GremlinLang());

  // Source-spawn steps (create anonymous traversals rooted at a step)
  static GraphTraversal V([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
    dynamic fifth = _anonUnspecified,
    dynamic sixth = _anonUnspecified,
  ]) => _a().V(first, second, third, fourth, fifth, sixth);

  static GraphTraversal E([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
    dynamic fifth = _anonUnspecified,
    dynamic sixth = _anonUnspecified,
  ]) => _a().E(first, second, third, fourth, fifth, sixth);

  static GraphTraversal inject([
    dynamic a = _anonUnspecified,
    dynamic b = _anonUnspecified,
    dynamic c = _anonUnspecified,
    dynamic d = _anonUnspecified,
    dynamic e = _anonUnspecified,
    dynamic f = _anonUnspecified,
    dynamic g = _anonUnspecified,
    dynamic h = _anonUnspecified,
    dynamic i = _anonUnspecified,
    dynamic j = _anonUnspecified,
    dynamic k = _anonUnspecified,
    dynamic l = _anonUnspecified,
    dynamic m = _anonUnspecified,
    dynamic n = _anonUnspecified,
    dynamic o = _anonUnspecified,
    dynamic p = _anonUnspecified,
    dynamic q = _anonUnspecified,
    dynamic r = _anonUnspecified,
    dynamic s = _anonUnspecified,
    dynamic t = _anonUnspecified,
    dynamic u = _anonUnspecified,
    dynamic v = _anonUnspecified,
    dynamic w = _anonUnspecified,
    dynamic x = _anonUnspecified,
    dynamic y = _anonUnspecified,
    dynamic z = _anonUnspecified,
    dynamic aa = _anonUnspecified,
    dynamic ab = _anonUnspecified,
    dynamic ac = _anonUnspecified,
    dynamic ad = _anonUnspecified,
  ]) => _a().inject(
    a,
    b,
    c,
    d,
    e,
    f,
    g,
    h,
    i,
    j,
    k,
    l,
    m,
    n,
    o,
    p,
    q,
    r,
    s,
    t,
    u,
    v,
    w,
    x,
    y,
    z,
    aa,
    ab,
    ac,
    ad,
  );

  static GraphTraversal addV([dynamic label = _anonUnspecified]) =>
      _a().addV(label);
  static GraphTraversal addE(dynamic label) => _a().addE(label);
  static GraphTraversal addLabel(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().addLabel(first, second, third);
  static GraphTraversal dropLabel(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().dropLabel(first, second, third);
  static GraphTraversal dropLabels() => _a().dropLabels();

  // Vertex/edge traversal steps
  static GraphTraversal out([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().out(first, second, third);
  static GraphTraversal in_([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().in_(first, second, third);
  static GraphTraversal both([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().both(first, second, third);
  static GraphTraversal outE([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().outE(first, second, third);
  static GraphTraversal inE([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().inE(first, second, third);
  static GraphTraversal bothE([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().bothE(first, second, third);
  static GraphTraversal outV() => _a().outV();
  static GraphTraversal inV() => _a().inV();
  static GraphTraversal bothV() => _a().bothV();
  static GraphTraversal otherV() => _a().otherV();
  static GraphTraversal to(
    dynamic directionOrTarget, [
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().to(directionOrTarget, first, second, third);
  static GraphTraversal toE(
    dynamic direction, [
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().toE(direction, first, second, third);
  static GraphTraversal toV(dynamic direction) => _a().toV(direction);

  // Property steps
  static GraphTraversal values([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().values(first, second, third);
  static GraphTraversal value() => _a().value();
  static GraphTraversal key() => _a().key();
  static GraphTraversal properties([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().properties(first, second, third);
  static GraphTraversal propertyMap([dynamic first = _anonUnspecified]) =>
      _a().propertyMap(first);
  static GraphTraversal elementMap([dynamic first = _anonUnspecified]) =>
      _a().elementMap(first);

  /// Takes the property keys as one List after a leading bool:
  /// `valueMap(true, ['a', 'b'])` sends `valueMap(true,'a','b')`.
  ///
  /// Java deprecates the form with a leading `bool`: as of release 3.4.0,
  /// deprecated in favor of valueMap(String...) in conjunction with
  /// with(String, Object).
  static GraphTraversal valueMap([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
  ]) => _a().valueMap(first, second);
  static GraphTraversal property(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
    dynamic fifth = _anonUnspecified,
    dynamic sixth = _anonUnspecified,
    dynamic seventh = _anonUnspecified,
    dynamic eighth = _anonUnspecified,
  ]) => _a().property(
    first,
    second,
    third,
    fourth,
    fifth,
    sixth,
    seventh,
    eighth,
  );

  // Identity / navigation
  static GraphTraversal id() => _a().id();
  // Java's __.label() is not deprecated.
  // ignore: deprecated_member_use_from_same_package
  static GraphTraversal label() => _a().label();
  static GraphTraversal labels() => _a().labels();
  static GraphTraversal identity() => _a().identity();
  static GraphTraversal constant(dynamic value) => _a().constant(value);
  static GraphTraversal element() => _a().element();
  static GraphTraversal index() => _a().index();

  // Filter steps
  static GraphTraversal has(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().has(first, second, third);
  static GraphTraversal hasLabel(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().hasLabel(first, second, third);
  static GraphTraversal hasId(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().hasId(first, second, third);
  static GraphTraversal hasNot(String key) => _a().hasNot(key);
  static GraphTraversal hasKey(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().hasKey(first, second, third);
  static GraphTraversal hasValue(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().hasValue(first, second, third);
  static GraphTraversal where(
    dynamic predicateOrTraversal, [
    dynamic predicate = _anonUnspecified,
  ]) => _a().where(predicateOrTraversal, predicate);
  static GraphTraversal is_(dynamic predicateOrValue) =>
      _a().is_(predicateOrValue);
  static GraphTraversal not(GraphTraversal notTraversal) =>
      _a().not(notTraversal);
  static GraphTraversal dedup([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().dedup(first, second, third);
  static GraphTraversal simplePath() => _a().simplePath();
  static GraphTraversal cyclicPath() => _a().cyclicPath();
  static GraphTraversal filter(dynamic first) => _a().filter(first);
  static GraphTraversal coin(dynamic probability) => _a().coin(probability);
  static GraphTraversal all(P predicate) => _a().all(predicate);
  static GraphTraversal any(P predicate) => _a().any(predicate);
  static GraphTraversal none(P predicate) => _a().none(predicate);
  static GraphTraversal timeLimit(int timeLimit) => _a().timeLimit(timeLimit);

  // Aggregation / reduction
  static GraphTraversal count([dynamic scope = _anonUnspecified]) =>
      _a().count(scope);
  static GraphTraversal sum([dynamic scope = _anonUnspecified]) =>
      _a().sum(scope);
  static GraphTraversal max([dynamic scope = _anonUnspecified]) =>
      _a().max(scope);
  static GraphTraversal min([dynamic scope = _anonUnspecified]) =>
      _a().min(scope);
  static GraphTraversal mean([dynamic scope = _anonUnspecified]) =>
      _a().mean(scope);
  static GraphTraversal fold([
    dynamic seed = _anonUnspecified,
    dynamic foldFunction = _anonUnspecified,
  ]) => _a().fold(seed, foldFunction);
  static GraphTraversal unfold() => _a().unfold();
  static GraphTraversal barrier([dynamic first = _anonUnspecified]) =>
      _a().barrier(first);

  // Map / select
  static GraphTraversal map(GraphTraversal mapTraversal) =>
      _a().map(mapTraversal);
  static GraphTraversal flatMap(GraphTraversal flatMapTraversal) =>
      _a().flatMap(flatMapTraversal);
  static GraphTraversal select(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
  ]) => _a().select(first, second, third, fourth);
  static GraphTraversal project(
    String projectKey, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
  ]) => _a().project(projectKey, second, third, fourth);

  // Logic
  static GraphTraversal and([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
  ]) => _a().and(first, second, third, fourth);
  static GraphTraversal or([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
  ]) => _a().or(first, second, third, fourth);

  // Ordering
  static GraphTraversal order([dynamic scope = _anonUnspecified]) =>
      _a().order(scope);

  // Path
  static GraphTraversal path() => _a().path();

  // Range / limit / tail
  static GraphTraversal limit(
    dynamic scopeOrCount, [
    dynamic count = _anonUnspecified,
  ]) => _a().limit(scopeOrCount, count);
  static GraphTraversal tail([
    dynamic scopeOrCount = _anonUnspecified,
    dynamic count = _anonUnspecified,
  ]) => _a().tail(scopeOrCount, count);
  static GraphTraversal range(
    dynamic start,
    dynamic end, [
    dynamic count = _anonUnspecified,
  ]) => _a().range(start, end, count);
  static GraphTraversal skip(
    dynamic scopeOrCount, [
    dynamic count = _anonUnspecified,
  ]) => _a().skip(scopeOrCount, count);

  // Branch steps
  static GraphTraversal branch(GraphTraversal branchTraversal) =>
      _a().branch(branchTraversal);
  static GraphTraversal choose(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().choose(first, second, third);
  static GraphTraversal optional(GraphTraversal optionalTraversal) =>
      _a().optional(optionalTraversal);
  static GraphTraversal union([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
  ]) => _a().union(first, second, third, fourth);
  static GraphTraversal coalesce([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
  ]) => _a().coalesce(first, second, third, fourth);
  static GraphTraversal repeat(
    dynamic traversalOrName, [
    dynamic traversal = _anonUnspecified,
  ]) => _a().repeat(traversalOrName, traversal);
  static GraphTraversal emit([
    dynamic traversalOrPredicate = _anonUnspecified,
  ]) => _a().emit(traversalOrPredicate);
  static GraphTraversal until(dynamic traversalOrPredicate) =>
      _a().until(traversalOrPredicate);
  static GraphTraversal times(int maxLoops) => _a().times(maxLoops);
  static GraphTraversal loops([dynamic loopName = _anonUnspecified]) =>
      _a().loops(loopName);
  static GraphTraversal local(GraphTraversal localTraversal) =>
      _a().local(localTraversal);

  // Matching
  /// Java deprecates the traversal form of `__.match()`: as of release 4.0.0,
  /// replaced by match(String) for declarative pattern matching.
  static GraphTraversal match(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
    dynamic fourth = _anonUnspecified,
    dynamic fifth = _anonUnspecified,
    dynamic sixth = _anonUnspecified,
  ]) => _a().match(first, second, third, fourth, fifth, sixth);
  static GraphTraversal as(
    String label, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().as(label, second, third);

  // Group / aggregate
  static GraphTraversal group([dynamic sideEffectKey = _anonUnspecified]) =>
      _a().group(sideEffectKey);
  static GraphTraversal groupCount([dynamic key = _anonUnspecified]) =>
      _a().groupCount(key);
  static GraphTraversal aggregate(String sideEffectKey) =>
      _a().aggregate(sideEffectKey);
  static GraphTraversal cap(
    String sideEffectKey, [
    dynamic second = _anonUnspecified,
  ]) => _a().cap(sideEffectKey, second);
  static GraphTraversal tree([dynamic key = _anonUnspecified]) =>
      _a().tree(key);
  static GraphTraversal sack([
    dynamic operatorOrTraversal = _anonUnspecified,
  ]) => _a().sack(operatorOrTraversal);
  static GraphTraversal sideEffect(GraphTraversal sideEffectTraversal) =>
      _a().sideEffect(sideEffectTraversal);
  static GraphTraversal subgraph(String sideEffectKey) =>
      _a().subgraph(sideEffectKey);
  static GraphTraversal mergeV([dynamic args = _anonUnspecified]) =>
      _a().mergeV(args);
  static GraphTraversal mergeE([dynamic args = _anonUnspecified]) =>
      _a().mergeE(args);

  // Math & misc
  static GraphTraversal math(String expression) => _a().math(expression);
  static GraphTraversal concat([
    dynamic first = _anonUnspecified,
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().concat(first, second, third);
  static GraphTraversal intersect(dynamic values) => _a().intersect(values);
  static GraphTraversal combine(dynamic values) => _a().combine(values);
  static GraphTraversal difference(dynamic values) => _a().difference(values);
  static GraphTraversal disjunct(dynamic values) => _a().disjunct(values);
  static GraphTraversal merge(dynamic values) => _a().merge(values);
  static GraphTraversal product(dynamic values) => _a().product(values);
  static GraphTraversal conjoin(String values) => _a().conjoin(values);
  static GraphTraversal length([dynamic scope = _anonUnspecified]) =>
      _a().length(scope);
  static GraphTraversal sample(
    dynamic scopeOrAmount, [
    dynamic amount = _anonUnspecified,
  ]) => _a().sample(scopeOrAmount, amount);
  static GraphTraversal split(
    dynamic separator, [
    dynamic delimiter = _anonUnspecified,
  ]) => _a().split(separator, delimiter);

  // String steps
  static GraphTraversal format(String format) => _a().format(format);
  static GraphTraversal asString([dynamic scope = _anonUnspecified]) =>
      _a().asString(scope);
  static GraphTraversal toLower([dynamic scope = _anonUnspecified]) =>
      _a().toLower(scope);
  static GraphTraversal toUpper([dynamic scope = _anonUnspecified]) =>
      _a().toUpper(scope);
  static GraphTraversal trim([dynamic scope = _anonUnspecified]) =>
      _a().trim(scope);
  static GraphTraversal lTrim([dynamic scope = _anonUnspecified]) =>
      _a().lTrim(scope);
  static GraphTraversal rTrim([dynamic scope = _anonUnspecified]) =>
      _a().rTrim(scope);
  static GraphTraversal reverse() => _a().reverse();
  static GraphTraversal replace(
    dynamic first,
    String second, [
    dynamic third = _anonUnspecified,
  ]) => _a().replace(first, second, third);
  static GraphTraversal substring(
    dynamic first, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().substring(first, second, third);

  // Type conversion steps
  static GraphTraversal asBool() => _a().asBool();
  static GraphTraversal asDate() => _a().asDate();
  static GraphTraversal asNumber([dynamic typeToken = _anonUnspecified]) =>
      _a().asNumber(typeToken);
  static GraphTraversal dateAdd(dynamic dateToken, int value) =>
      _a().dateAdd(dateToken, value);
  static GraphTraversal dateDiff(dynamic other) => _a().dateDiff(other);

  // Service / call step
  static GraphTraversal call(
    String procedure, [
    dynamic second = _anonUnspecified,
    dynamic third = _anonUnspecified,
  ]) => _a().call(procedure, second, third);

  // Discard / fail
  static GraphTraversal discard() => _a().discard();
  static GraphTraversal fail([dynamic message = _anonUnspecified]) =>
      _a().fail(message);

  // Mutation steps
  static GraphTraversal drop() => _a().drop();
}
