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

import 'dart:async';

import '../driver/remote_connection.dart';
import '../driver/transaction.dart';
import '../structure/graph.dart';
import 'gremlin_lang.dart';
import 'gvalue.dart';
import 'traversal.dart';
import 'traversal_strategy.dart';

const Object _unspecified = Object();

/// The graph computer of Java's `Computer.compute()`, which lets the graph
/// choose its own.
const _defaultGraphComputer =
    'org.apache.tinkerpop.gremlin.process.computer.GraphComputer';

// ---------------------------------------------------------------------------
// GraphTraversalSource
// ---------------------------------------------------------------------------

class GraphTraversalSource {
  final Graph graph;
  final TraversalStrategies traversalStrategies;
  final GremlinLang gremlinLang;
  final RemoteConnection? remoteConnection;
  final String? traversalSource;

  GraphTraversalSource(
    this.graph,
    this.traversalStrategies, [
    GremlinLang? gremlinLang,
    this.remoteConnection,
    this.traversalSource,
  ]) : gremlinLang = gremlinLang ?? GremlinLang();

  GraphTraversalSource _spawn([GremlinLang? gl]) => GraphTraversalSource(
    graph,
    TraversalStrategies(traversalStrategies),
    gl ?? GremlinLang(gremlinLang),
    remoteConnection,
    traversalSource,
  );

  GraphTraversal _spawnTraversal(GremlinLang gl) =>
      GraphTraversal(graph, traversalStrategies, gl);

  // ---- Source modifiers ----------------------------------------------------

  GraphTraversalSource withStrategies([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) {
    final gl = GremlinLang(gremlinLang)
      ..addSource(
        'withStrategies',
        _strategyArgs([first, second, third, fourth]),
      );
    return _spawn(gl);
  }

  /// Runs the traversal on a graph computer: adds a [VertexProgramStrategy]
  /// built from the same parameters. With no [graphComputer], and no
  /// `graphComputer` key in [configuration], the server's default graph
  /// computer is used, as Java's `withComputer()` does.
  GraphTraversalSource withComputer({
    String? graphComputer,
    int? workers,
    String? persist,
    String? result,
    GraphTraversal? vertices,
    GraphTraversal? edges,
    Map<String, dynamic>? configuration,
  }) => withStrategies(
    VertexProgramStrategy(
      graphComputer:
          graphComputer ??
          (configuration?.containsKey('graphComputer') ?? false
              ? null
              : _defaultGraphComputer),
      workers: workers,
      persist: persist,
      result: result,
      vertices: vertices,
      edges: edges,
      configuration: configuration,
    ),
  );

  /// Removes named strategies from the traversal compilation pipeline.
  ///
  /// Strategy names should match the simple class name used by the server
  /// (e.g. `'ConnectiveStrategy'`, `'ReadOnlyStrategy'`).
  GraphTraversalSource withoutStrategies([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) {
    final gl = GremlinLang(gremlinLang)
      ..addSource(
        'withoutStrategies',
        _strategyArgs([first, second, third, fourth]),
      );
    return _spawn(gl);
  }

  GraphTraversalSource with_(String key, [dynamic value = _unspecified]) {
    final val = identical(value, _unspecified) ? true : value;
    // As Java's TraversalSource.with: a new OptionsStrategy holding the earlier
    // options and this one, so no earlier OptionsStrategy is mutated.
    final opts = gremlinLang.getOptionsStrategies();
    final merged = <String, dynamic>{
      if (opts.isNotEmpty) ...opts.last.configuration,
      key: val,
    };
    return withStrategies(OptionsStrategy(merged));
  }

  GraphTraversalSource withBulk(bool useBulk) =>
      _spawn(GremlinLang(gremlinLang)..addSource('withBulk', [useBulk]));

  GraphTraversalSource withPath() =>
      _spawn(GremlinLang(gremlinLang)..addSource('withPath'));

  GraphTraversalSource withSack(
    dynamic initialValue, [
    dynamic mergeOperator = _unspecified,
  ]) => _spawn(
    GremlinLang(gremlinLang)..addSource(
      'withSack',
      _varArgs([initialValue, mergeOperator], spread: false),
    ),
  );

  GraphTraversalSource withSideEffect(
    String key,
    dynamic initialValue, [
    dynamic reducer = _unspecified,
  ]) => _spawn(
    GremlinLang(gremlinLang)..addSource(
      'withSideEffect',
      _varArgs([key, initialValue, reducer], spread: false),
    ),
  );

  // ---- Spawn traversals ----------------------------------------------------

  GraphTraversal V([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
    dynamic fifth = _unspecified,
    dynamic sixth = _unspecified,
  ]) => _spawnTraversal(
    GremlinLang(gremlinLang)..addStep(
      'V',
      _varArgs([first, second, third, fourth, fifth, sixth], spread: true),
    ),
  );

  GraphTraversal E([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
    dynamic fifth = _unspecified,
    dynamic sixth = _unspecified,
  ]) => _spawnTraversal(
    GremlinLang(gremlinLang)..addStep(
      'E',
      _varArgs([first, second, third, fourth, fifth, sixth], spread: true),
    ),
  );

  GraphTraversal addV([dynamic label = _unspecified]) => _spawnTraversal(
    GremlinLang(gremlinLang)..addStep('addV', _varArgs([label], spread: true)),
  );

  GraphTraversal addE(dynamic label) =>
      _spawnTraversal(GremlinLang(gremlinLang)..addStep('addE', [label]));

  /// Spawns a traversal from a declarative pattern [matchQuery], with
  /// optional query [params]. An explicit `null` [params] is sent as `null`.
  GraphTraversal match(String matchQuery, [dynamic params = _unspecified]) =>
      _spawnTraversal(
        GremlinLang(gremlinLang)
          ..addStep('match', _varArgs([matchQuery, params], spread: false)),
      );

  GraphTraversal mergeV(dynamic searchCreate) => _spawnTraversal(
    GremlinLang(gremlinLang)..addStep('mergeV', [searchCreate]),
  );

  GraphTraversal mergeE(dynamic searchCreate) => _spawnTraversal(
    GremlinLang(gremlinLang)..addStep('mergeE', [searchCreate]),
  );

  GraphTraversal inject([
    dynamic a = _unspecified,
    dynamic b = _unspecified,
    dynamic c = _unspecified,
    dynamic d = _unspecified,
    dynamic e = _unspecified,
    dynamic f = _unspecified,
    dynamic g = _unspecified,
    dynamic h = _unspecified,
    dynamic i = _unspecified,
    dynamic j = _unspecified,
    dynamic k = _unspecified,
    dynamic l = _unspecified,
    dynamic m = _unspecified,
    dynamic n = _unspecified,
    dynamic o = _unspecified,
    dynamic p = _unspecified,
    dynamic q = _unspecified,
    dynamic r = _unspecified,
    dynamic s = _unspecified,
    dynamic t = _unspecified,
    dynamic u = _unspecified,
    dynamic v = _unspecified,
    dynamic w = _unspecified,
    dynamic x = _unspecified,
    dynamic y = _unspecified,
    dynamic z = _unspecified,
    dynamic aa = _unspecified,
    dynamic ab = _unspecified,
    dynamic ac = _unspecified,
    dynamic ad = _unspecified,
  ]) => _spawnTraversal(
    GremlinLang(gremlinLang)..addStep(
      'inject',
      _varArgs([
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
      ], spread: false),
    ),
  );

  GraphTraversal io(String file) =>
      _spawnTraversal(GremlinLang(gremlinLang)..addStep('io', [file]));

  GraphTraversal call([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _spawnTraversal(
    GremlinLang(gremlinLang)
      ..addStep('call', _varArgs([first, second, third], spread: false)),
  );

  GraphTraversal union([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _spawnTraversal(
    GremlinLang(
      gremlinLang,
    )..addStep('union', _varArgs([first, second, third, fourth], spread: true)),
  );

  Transaction tx() {
    if (remoteConnection == null) {
      throw StateError('Transactions require a remote traversal source');
    }
    return remoteConnection!.tx(traversalSource);
  }

  /// Runs [work] in a new transaction and returns its value.
  ///
  /// Calls `tx().begin()`, passes the transaction-bound source to [work],
  /// and commits once [work] completes. The transaction runs exactly once,
  /// with no retry.
  ///
  /// If [work] throws, the transaction is rolled back and the error is
  /// rethrown with its stack trace. If the commit throws, a rollback is
  /// attempted and the commit error is rethrown. A rollback that fails during
  /// this cleanup is discarded and never replaces the first error; the
  /// library does no logging.
  ///
  /// Throws the [StateError] of [tx] on a source without a remote connection.
  Future<R> executeInTx<R>(
    FutureOr<R> Function(GraphTraversalSource gtx) work,
  ) async {
    final transaction = tx();
    final gtx = await transaction.begin();

    final R result;
    try {
      result = await work(gtx);
    } catch (error, stackTrace) {
      await _rollbackQuietly(transaction);
      Error.throwWithStackTrace(error, stackTrace);
    }

    try {
      await transaction.commit();
    } catch (error, stackTrace) {
      await _rollbackQuietly(transaction);
      Error.throwWithStackTrace(error, stackTrace);
    }
    return result;
  }

  static Future<void> _rollbackQuietly(Transaction transaction) async {
    try {
      await transaction.rollback();
    } catch (_) {
      // The error that led to the rollback is the one the caller sees.
    }
  }

  @override
  String toString() => 'graphtraversalsource[$graph]';
}

/// The strategies of withStrategies and withoutStrategies, given as varargs
/// or as one list. An empty list adds no strategy, as an empty Java array does.
List<dynamic> _strategyArgs(List<dynamic> args) {
  final values = _varArgs(args, spread: true) ?? [];
  return values.length == 1 && values.first is List && values.first.isEmpty
      ? []
      : values;
}

/// The arguments a step sends: [args] up to the last one the caller passed.
/// An explicit `null` is an argument and is sent as `null`. Returns null when
/// no argument was passed, so the step renders with empty parentheses.
///
/// With [spread], a lone `List` in the first varargs position [at] (after the
/// [at] fixed arguments) is the varargs list, as Java unrolls a collection
/// passed to a varargs parameter; without it a `List` is one value. An empty
/// lone list is not spread: that would drop the argument entirely and emit
/// invalid gremlin such as `hasId()`.
List<dynamic>? _varArgs(
  List<dynamic> args, {
  required bool spread,
  int at = 0,
}) {
  final values = List<dynamic>.from(args);
  while (values.isNotEmpty && identical(values.last, _unspecified)) {
    values.removeLast();
  }
  if (values.isEmpty) return null;
  if (spread && values.length == at + 1) {
    final last = values[at];
    if (last is List && last.isNotEmpty) return [...values.take(at), ...last];
  }
  return values;
}

/// Whether [arg] is a Scope token, which comes before the varargs of dedup.
bool _isScope(dynamic arg) => arg is Scope;

/// Whether [arg] is a Pop token, which comes before the varargs of select.
bool _isPop(dynamic arg) => arg is Pop;

/// Throws an [ArgumentError] when [arg] is a [GValue]: the grammar takes no
/// variable in this position of [step].
dynamic _noGValue(String step, dynamic arg) {
  if (arg is GValue) {
    throw ArgumentError.value(arg, 'value', '$step() does not take a GValue');
  }
  return arg;
}

/// A [Vertex] given to from() or to() is sent as `__.V(id)`, as Java's
/// from(Vertex) and to(Vertex) do; the grammar takes no bare vertex there.
dynamic _vertexTarget(dynamic target) =>
    target is Vertex ? (GremlinLang()..addStep('V', [target.id])) : target;

// ---------------------------------------------------------------------------
// GraphTraversal — the core DSL
// Step methods append to this traversal's GremlinLang and return this, as in
// Java and the other GLVs. Use clone() to branch from a partial traversal.
// ---------------------------------------------------------------------------

class GraphTraversal extends Traversal {
  GraphTraversal(super.graph, super.strategies, super.gl);

  GraphTraversal _step(String name, [List<dynamic>? args]) {
    if (isLocked) {
      throw StateError(
        'The traversal has already been submitted; use clone() to build another',
      );
    }
    gremlinLang.addStep(name, args);
    return this;
  }

  /// Returns a copy of this traversal that has not been submitted, so it
  /// can be extended without changing this one.
  GraphTraversal clone() =>
      GraphTraversal(graph, traversalStrategies, GremlinLang(gremlinLang));

  // ---- Map steps -----------------------------------------------------------

  GraphTraversal map(GraphTraversal mapTraversal) =>
      _step('map', [mapTraversal]);

  GraphTraversal flatMap(GraphTraversal flatMapTraversal) =>
      _step('flatMap', [flatMapTraversal]);

  GraphTraversal id() => _step('id');

  @Deprecated('As of release 4.0.0, replaced by labels().')
  GraphTraversal label() => _step('label');

  GraphTraversal labels() => _step('labels');

  GraphTraversal identity() => _step('identity');

  GraphTraversal constant(dynamic value) =>
      _step('constant', [_noGValue('constant', value)]);

  GraphTraversal V([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
    dynamic fifth = _unspecified,
    dynamic sixth = _unspecified,
  ]) => _step(
    'V',
    _varArgs([first, second, third, fourth, fifth, sixth], spread: true),
  );

  GraphTraversal E([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
    dynamic fifth = _unspecified,
    dynamic sixth = _unspecified,
  ]) => _step(
    'E',
    _varArgs([first, second, third, fourth, fifth, sixth], spread: true),
  );

  GraphTraversal inject([
    dynamic a = _unspecified,
    dynamic b = _unspecified,
    dynamic c = _unspecified,
    dynamic d = _unspecified,
    dynamic e = _unspecified,
    dynamic f = _unspecified,
    dynamic g = _unspecified,
    dynamic h = _unspecified,
    dynamic i = _unspecified,
    dynamic j = _unspecified,
    dynamic k = _unspecified,
    dynamic l = _unspecified,
    dynamic m = _unspecified,
    dynamic n = _unspecified,
    dynamic o = _unspecified,
    dynamic p = _unspecified,
    dynamic q = _unspecified,
    dynamic r = _unspecified,
    dynamic s = _unspecified,
    dynamic t = _unspecified,
    dynamic u = _unspecified,
    dynamic v = _unspecified,
    dynamic w = _unspecified,
    dynamic x = _unspecified,
    dynamic y = _unspecified,
    dynamic z = _unspecified,
    dynamic aa = _unspecified,
    dynamic ab = _unspecified,
    dynamic ac = _unspecified,
    dynamic ad = _unspecified,
  ]) => _step(
    'inject',
    _varArgs([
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
    ], spread: false),
  );

  GraphTraversal to(
    dynamic directionOrTarget, [
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step(
    'to',
    _varArgs(
      [_vertexTarget(_noGValue('to', directionOrTarget)), first, second, third],
      spread: true,
      at: 1,
    ),
  );

  GraphTraversal from(dynamic fromStepLabelOrVertex) =>
      _step('from', [_vertexTarget(_noGValue('from', fromStepLabelOrVertex))]);

  GraphTraversal out([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('out', _varArgs([first, second, third], spread: true));

  GraphTraversal in_([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('in', _varArgs([first, second, third], spread: true));

  GraphTraversal both([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('both', _varArgs([first, second, third], spread: true));

  GraphTraversal outE([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('outE', _varArgs([first, second, third], spread: true));

  GraphTraversal inE([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('inE', _varArgs([first, second, third], spread: true));

  GraphTraversal bothE([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('bothE', _varArgs([first, second, third], spread: true));

  GraphTraversal outV() => _step('outV');

  GraphTraversal inV() => _step('inV');

  GraphTraversal bothV() => _step('bothV');

  GraphTraversal otherV() => _step('otherV');

  GraphTraversal order([dynamic scope = _unspecified]) =>
      _step('order', _varArgs([scope], spread: false));

  GraphTraversal properties([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('properties', _varArgs([first, second, third], spread: true));

  GraphTraversal values([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('values', _varArgs([first, second, third], spread: true));

  GraphTraversal propertyMap([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step(
    'propertyMap',
    _varArgs([first, second, third, fourth], spread: true),
  );

  GraphTraversal elementMap([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step(
    'elementMap',
    _varArgs([first, second, third, fourth], spread: true),
  );

  /// Java deprecates the form with a leading `bool` (`valueMap(true, 'a')`):
  /// as of release 3.4.0, deprecated in favor of valueMap(String...) in
  /// conjunction with with(String, Object) or simple prefer
  /// elementMap(String...).
  GraphTraversal valueMap([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step(
    'valueMap',
    _varArgs(
      [first, second, third, fourth],
      spread: true,
      at: first is bool ? 1 : 0,
    ),
  );

  GraphTraversal select(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step(
    'select',
    _varArgs(
      [first, second, third, fourth],
      spread: true,
      at: _isPop(first) ? 1 : 0,
    ),
  );

  GraphTraversal by([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
  ]) => _step('by', _varArgs([first, second], spread: false));

  GraphTraversal fold([
    dynamic seed = _unspecified,
    dynamic foldFunction = _unspecified,
  ]) => _step('fold', _varArgs([seed, foldFunction], spread: false));

  GraphTraversal unfold() => _step('unfold');

  GraphTraversal path() => _step('path');

  GraphTraversal limit(dynamic first, [dynamic second = _unspecified]) =>
      _step('limit', _varArgs([first, second], spread: false));

  GraphTraversal tail([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
  ]) => _step('tail', _varArgs([first, second], spread: false));

  GraphTraversal range(
    dynamic first,
    dynamic second, [
    dynamic third = _unspecified,
  ]) => _step('range', _varArgs([first, second, third], spread: false));

  GraphTraversal skip(dynamic first, [dynamic second = _unspecified]) =>
      _step('skip', _varArgs([first, second], spread: false));

  GraphTraversal sample(dynamic first, [dynamic second = _unspecified]) =>
      _step('sample', _varArgs([first, second], spread: false));

  GraphTraversal count([dynamic scope = _unspecified]) =>
      _step('count', _varArgs([scope], spread: false));

  GraphTraversal sum([dynamic scope = _unspecified]) =>
      _step('sum', _varArgs([scope], spread: false));

  GraphTraversal max([dynamic scope = _unspecified]) =>
      _step('max', _varArgs([scope], spread: false));

  GraphTraversal min([dynamic scope = _unspecified]) =>
      _step('min', _varArgs([scope], spread: false));

  GraphTraversal mean([dynamic scope = _unspecified]) =>
      _step('mean', _varArgs([scope], spread: false));

  GraphTraversal group([dynamic sideEffectKey = _unspecified]) =>
      _step('group', _varArgs([sideEffectKey], spread: false));

  GraphTraversal groupCount([dynamic sideEffectKey = _unspecified]) =>
      _step('groupCount', _varArgs([sideEffectKey], spread: false));

  GraphTraversal tree([dynamic sideEffectKey = _unspecified]) =>
      _step('tree', _varArgs([sideEffectKey], spread: false));

  // ---- Filter steps --------------------------------------------------------

  GraphTraversal filter(dynamic traversalOrPredicate) =>
      _step('filter', [traversalOrPredicate]);

  GraphTraversal has(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('has', _varArgs([first, second, third], spread: false));

  GraphTraversal hasLabel(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('hasLabel', _varArgs([first, second, third], spread: true));

  GraphTraversal hasId(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('hasId', _varArgs([first, second, third], spread: true));

  GraphTraversal hasKey(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('hasKey', _varArgs([first, second, third], spread: true));

  GraphTraversal hasValue(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('hasValue', _varArgs([first, second, third], spread: false));

  GraphTraversal hasNot(String key) => _step('hasNot', [key]);

  GraphTraversal and([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step('and', _varArgs([first, second, third, fourth], spread: true));

  GraphTraversal or([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step('or', _varArgs([first, second, third, fourth], spread: true));

  GraphTraversal not(GraphTraversal notTraversal) =>
      _step('not', [notTraversal]);

  GraphTraversal where(dynamic first, [dynamic second = _unspecified]) =>
      _step('where', _varArgs([first, second], spread: false));

  GraphTraversal is_(dynamic predicateOrValue) =>
      _step('is', [predicateOrValue]);

  GraphTraversal dedup([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step(
    'dedup',
    _varArgs([first, second, third], spread: true, at: _isScope(first) ? 1 : 0),
  );

  GraphTraversal simplePath() => _step('simplePath');

  GraphTraversal cyclicPath() => _step('cyclicPath');

  // ---- Side-effect steps ---------------------------------------------------

  GraphTraversal sideEffect(GraphTraversal sideEffectTraversal) =>
      _step('sideEffect', [sideEffectTraversal]);

  GraphTraversal call(
    String procedure, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('call', _varArgs([procedure, second, third], spread: false));

  GraphTraversal aggregate(String sideEffectKey) =>
      _step('aggregate', [sideEffectKey]);

  GraphTraversal subgraph(String key) => _step('subgraph', [key]);

  GraphTraversal cap(
    String sideEffectKey, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step(
    'cap',
    _varArgs([sideEffectKey, second, third], spread: true, at: 1),
  );

  GraphTraversal timeLimit(int timeLimit) => _step('timeLimit', [timeLimit]);

  GraphTraversal profile([dynamic sideEffectKey = _unspecified]) =>
      _step('profile', _varArgs([sideEffectKey], spread: false));

  GraphTraversal property(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
    dynamic fifth = _unspecified,
    dynamic sixth = _unspecified,
    dynamic seventh = _unspecified,
    dynamic eighth = _unspecified,
  ]) => _step(
    'property',
    _varArgs([
      first,
      second,
      third,
      fourth,
      fifth,
      sixth,
      seventh,
      eighth,
    ], spread: false),
  );

  // ---- Branch steps --------------------------------------------------------

  GraphTraversal branch(GraphTraversal branchTraversal) =>
      _step('branch', [branchTraversal]);

  GraphTraversal choose(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('choose', _varArgs([first, second, third], spread: false));

  GraphTraversal optional(GraphTraversal optionalTraversal) =>
      _step('optional', [optionalTraversal]);

  GraphTraversal union([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step('union', _varArgs([first, second, third, fourth], spread: true));

  GraphTraversal coalesce([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) =>
      _step('coalesce', _varArgs([first, second, third, fourth], spread: true));

  GraphTraversal repeat(dynamic first, [dynamic second = _unspecified]) =>
      _step('repeat', _varArgs([first, second], spread: false));

  GraphTraversal emit([dynamic first = _unspecified]) =>
      _step('emit', _varArgs([first], spread: false));

  GraphTraversal until(dynamic traversalOrPredicate) =>
      _step('until', [traversalOrPredicate]);

  GraphTraversal times(int maxLoops) => _step('times', [maxLoops]);

  GraphTraversal local(GraphTraversal localTraversal) =>
      _step('local', [localTraversal]);

  // ---- Mutation steps ------------------------------------------------------

  GraphTraversal addV([dynamic first = _unspecified]) =>
      _step('addV', _varArgs([first], spread: true));

  GraphTraversal addE(dynamic label) => _step('addE', [label]);

  /// Adds labels to the current element: label strings, or traversals that
  /// produce them. A lone List is the list of labels.
  GraphTraversal addLabel(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('addLabel', _varArgs([first, second, third], spread: true));

  /// Removes labels from the current element: label strings, or traversals
  /// that produce them. A lone List is the list of labels.
  GraphTraversal dropLabel(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('dropLabel', _varArgs([first, second, third], spread: true));

  GraphTraversal dropLabels() => _step('dropLabels');

  GraphTraversal drop() => _step('drop');

  GraphTraversal mergeV([dynamic args = _unspecified]) =>
      _step('mergeV', args != _unspecified ? [args] : null);

  GraphTraversal mergeE([dynamic args = _unspecified]) =>
      _step('mergeE', args != _unspecified ? [args] : null);

  GraphTraversal option(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('option', _varArgs([first, second, third], spread: false));

  // ---- Math / string steps -------------------------------------------------

  GraphTraversal math(String expression) => _step('math', [expression]);

  GraphTraversal concat([
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('concat', _varArgs([first, second, third], spread: true));

  GraphTraversal toLower([dynamic scope = _unspecified]) =>
      _step('toLower', _varArgs([scope], spread: false));

  GraphTraversal toUpper([dynamic scope = _unspecified]) =>
      _step('toUpper', _varArgs([scope], spread: false));

  GraphTraversal trim([dynamic scope = _unspecified]) =>
      _step('trim', _varArgs([scope], spread: false));

  GraphTraversal lTrim([dynamic scope = _unspecified]) =>
      _step('lTrim', _varArgs([scope], spread: false));

  GraphTraversal rTrim([dynamic scope = _unspecified]) =>
      _step('rTrim', _varArgs([scope], spread: false));

  GraphTraversal length([dynamic scope = _unspecified]) =>
      _step('length', _varArgs([scope], spread: false));

  GraphTraversal reverse() => _step('reverse');

  GraphTraversal replace(
    dynamic first,
    String second, [
    dynamic third = _unspecified,
  ]) => _step('replace', _varArgs([first, second, third], spread: false));

  GraphTraversal split(dynamic first, [dynamic second = _unspecified]) =>
      _step('split', _varArgs([first, second], spread: false));

  GraphTraversal substring(
    dynamic first, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('substring', _varArgs([first, second, third], spread: false));

  GraphTraversal asString([dynamic scope = _unspecified]) =>
      _step('asString', _varArgs([scope], spread: false));

  // ---- Misc steps ----------------------------------------------------------

  GraphTraversal as(
    String stepLabel, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step('as', _varArgs([stepLabel, second, third], spread: true, at: 1));

  GraphTraversal barrier([dynamic first = _unspecified]) =>
      _step('barrier', _varArgs([first], spread: false));

  GraphTraversal index() => _step('index');

  GraphTraversal none(P predicate) => _step('none', [predicate]);

  GraphTraversal read() => _step('read');

  GraphTraversal write() => _step('write');

  GraphTraversal with_(String key, [dynamic value = _unspecified]) =>
      _step('with', _varArgs([key, value], spread: false));

  GraphTraversal coin(dynamic probability) =>
      _step('coin', [_noGValue('coin', probability)]);

  GraphTraversal element() => _step('element');

  GraphTraversal discard() => _step('discard');

  GraphTraversal fail([dynamic message = _unspecified]) =>
      _step('fail', _varArgs([message], spread: false));

  GraphTraversal intersect(dynamic values) => _step('intersect', [values]);

  GraphTraversal any(P predicate) => _step('any', [predicate]);

  GraphTraversal all(P predicate) => _step('all', [predicate]);

  GraphTraversal difference(dynamic values) => _step('difference', [values]);

  GraphTraversal product(dynamic values) => _step('product', [values]);

  GraphTraversal combine(dynamic values) => _step('combine', [values]);

  GraphTraversal merge(dynamic values) => _step('merge', [values]);

  // ---- Additional steps ----

  GraphTraversal sack([dynamic sackOperator = _unspecified]) =>
      _step('sack', _varArgs([sackOperator], spread: false));

  GraphTraversal loops([dynamic loopName = _unspecified]) =>
      _step('loops', _varArgs([loopName], spread: false));

  /// A String [queryOrTraversal] is match(String[, Map]): [second] is the
  /// params map and a third argument is an [ArgumentError]. Otherwise every
  /// argument is a traversal and a lone List of traversals is spread.
  ///
  /// Java deprecates the traversal form (`match(Anon.as('a').out())`): as of
  /// release 4.0.0, replaced by match(String) for declarative pattern
  /// matching.
  GraphTraversal match(
    dynamic queryOrTraversal, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
    dynamic fifth = _unspecified,
    dynamic sixth = _unspecified,
  ]) {
    final rest = [third, fourth, fifth, sixth];
    if (queryOrTraversal is String) {
      if (!rest.every((arg) => identical(arg, _unspecified))) {
        throw ArgumentError(
          'match(String) takes a query and an optional params map',
        );
      }
      return _step(
        'match',
        _varArgs([queryOrTraversal, second], spread: false),
      );
    }
    return _step(
      'match',
      _varArgs([queryOrTraversal, second, ...rest], spread: true),
    );
  }

  GraphTraversal project(
    String projectKey, [
    dynamic second = _unspecified,
    dynamic third = _unspecified,
    dynamic fourth = _unspecified,
  ]) => _step(
    'project',
    _varArgs([projectKey, second, third, fourth], spread: true, at: 1),
  );

  GraphTraversal conjoin(String delimiter) => _step('conjoin', [delimiter]);

  /// Computes the set-theoretic disjunction (symmetric difference) of the
  /// incoming list/set traverser and [values] (a literal list or a traversal).
  GraphTraversal disjunct(dynamic values) => _step('disjunct', [values]);

  GraphTraversal format(String template) => _step('format', [template]);

  GraphTraversal value() => _step('value');

  GraphTraversal key() => _step('key');

  GraphTraversal toV(dynamic direction) => _step('toV', [direction]);

  GraphTraversal toE(
    dynamic direction, [
    dynamic first = _unspecified,
    dynamic second = _unspecified,
    dynamic third = _unspecified,
  ]) => _step(
    'toE',
    _varArgs([direction, first, second, third], spread: true, at: 1),
  );

  GraphTraversal asBool() => _step('asBool');

  GraphTraversal asDate() => _step('asDate');

  GraphTraversal asNumber([dynamic typeToken = _unspecified]) =>
      _step('asNumber', _varArgs([typeToken], spread: false));

  GraphTraversal dateAdd(dynamic dateToken, int value) =>
      _step('dateAdd', [dateToken, value]);

  GraphTraversal dateDiff(dynamic first) => _step('dateDiff', [first]);

  // ---- OLAP steps ----

  GraphTraversal pageRank([dynamic alpha = _unspecified]) =>
      _step('pageRank', _varArgs([alpha], spread: false));

  GraphTraversal peerPressure() => _step('peerPressure');

  GraphTraversal connectedComponent() => _step('connectedComponent');

  GraphTraversal shortestPath() => _step('shortestPath');
}
