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

import 'dart:io';

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';

import '../../tool/gen_anon_corpus.dart' show generateAnonCorpus;
import 'anon_corpus_cases.dart';

// The render corpus: render-corpus.tsv gives, per Java overload, the gremlin
// gremlin-dart must send, and DartRenderCorpusTest (src/test/java) checks
// that the text builds the same traversal as Java's. This test renders each
// row's Dart call and checks that every overload in java-overloads.tsv has
// either a corpus row or an exclusion.

const _resources = 'src/test/resources';

/// The changes that may own a temporary exclusion. After them, an owner is a
/// JIRA issue.
const allowedExclusionOwners = <String>{
  'A0b', 'A0c', 'A0d', 'A0e', 'A0f', 'A2', 'A3', 'A4a', 'A4b-2', //
  'A5a', 'A5b', 'A5c', 'A5d', 'A5e', 'A6a', 'A8', 'T9',
};

final _jiraOwner = RegExp(r'^TINKERPOP-\d+$');

GraphTraversalSource _g() =>
    GraphTraversalSource(Graph(), TraversalStrategies());

/// The Dart call of each corpus case id.
final class _Point {
  final int x;
  final int y;
  _Point(this.x, this.y);
}

final class _Uint8 {
  final int value;
  _Uint8(this.value);
}

// A source whose GremlinLang renders _Point and _Uint8 through their adapters.
GraphTraversalSource _gWithPdts() => GraphTraversalSource(
  Graph(),
  TraversalStrategies(),
  GremlinLang.withPdtRegistry(
    PdtRegistry()
      ..register<_Point>(
        'Point',
        fromFields: (f) => _Point(f['x'] as int, f['y'] as int),
        toFields: (p) => {'x': p.x, 'y': p.y},
      )
      ..registerPrimitive<_Uint8>(
        'Uint8',
        parse: (v) => _Uint8(int.parse(v)),
        format: (u) => '${u.value}',
      ),
  ),
);

final Map<String, Traversal Function(GraphTraversalSource g)> corpusCases = {
  'source-V-none': (g) => g.V(),
  'source-E-objects': (g) => g.E(1, 1),
  'source-E-traversal': (g) => g.E(Anon.out()),
  'source-E-list': (g) => g.E([1, 2]),
  'source-E-null': (g) => g.E(null),
  'source-V-traversal': (g) => g.V(Anon.out()),
  'source-V-list': (g) => g.V([1, 2]),
  'source-V-null': (g) => g.V(null),
  'source-addE-string': (g) => g.addE('a'),
  'source-addE-traversal': (g) => g.addE(Anon.out()),
  'source-addV-none': (g) => g.addV(),
  'source-addV-strings': (g) => g.addV(['a', 'b', 'c']),
  'source-addV-traversals': (g) => g.addV([Anon.out(), Anon.out(), Anon.in_()]),
  'source-match-string': (g) => g.match('MATCH (n) RETURN n'),
  'source-match-string-map': (g) => g.match('MATCH (n) RETURN n', {'a': 1}),
  'source-call-none': (g) => g.call(),
  'source-call-string': (g) => g.call('a'),
  'source-call-string-map': (g) => g.call('a', {'a': 1}),
  'source-call-string-map-traversal': (g) => g.call('a', {'a': 1}, Anon.out()),
  'source-call-string-traversal': (g) => g.call('a', Anon.out()),
  'source-inject-objects': (g) => g.inject(1, 1),
  'source-inject-decimal-123.45': (g) => g.inject(GDecimal.parse('123.45')),
  'source-inject-decimal-0.05': (g) => g.inject(GDecimal.parse('0.05')),
  'source-inject-decimal-neg-0.05': (g) => g.inject(GDecimal.parse('-0.05')),
  'source-inject-decimal-0': (g) => g.inject(GDecimal.parse('0')),
  'source-inject-decimal-0.00': (g) => g.inject(GDecimal.parse('0.00')),
  'source-inject-decimal-123': (g) => g.inject(GDecimal.parse('123')),
  'source-inject-decimal-12E2': (g) => g.inject(GDecimal.parse('12E2')),
  'source-inject-decimal-neg-12E2': (g) => g.inject(GDecimal.parse('-12E2')),
  'source-inject-char-a': (g) => g.inject(GChar(0x61)),
  'source-inject-char-quote': (g) => g.inject(GChar(0x27)),
  'source-inject-char-backslash': (g) => g.inject(GChar(0x5C)),
  'source-inject-char-e-acute': (g) => g.inject(GChar(0xE9)),
  'source-inject-duration-0-0': (g) => g.inject(Duration.zero),
  'source-inject-duration-5-0': (g) => g.inject(Duration(seconds: 5)),
  'source-inject-duration-neg-0.5': (g) =>
      g.inject(Duration(milliseconds: -500)),
  'source-inject-duration-neg-1.5': (g) =>
      g.inject(Duration(milliseconds: -1500)),
  'source-inject-list': (g) => g.inject([1, 2]),
  'source-inject-null': (g) => g.inject(null),
  'source-inject-composite-pdt': (g) =>
      g.inject(CompositePdt('Point', {'x': 1, 'y': 2})),
  'source-inject-primitive-pdt': (g) => g.inject(PrimitivePdt('Uint8', '5')),
  'source-inject-registered-composite-pdt': (_) =>
      _gWithPdts().inject(_Point(1, 2)),
  'source-inject-registered-primitive-pdt': (_) =>
      _gWithPdts().inject(_Uint8(5)),
  'source-io-string': (g) => g.io('a'),
  'source-mergeE-map': (g) => g.mergeE({'a': 1}),
  'source-mergeE-direction-alias': (g) =>
      g.mergeE({Direction.from: 1, Direction.to: 2}),
  'source-mergeE-traversal': (g) => g.mergeE(Anon.out()),
  'source-mergeE-null': (g) => g.mergeE(null),
  'source-mergeV-map': (g) => g.mergeV({'a': 1}),
  'source-mergeV-traversal': (g) => g.mergeV(Anon.out()),
  'source-mergeV-null': (g) => g.mergeV(null),
  'source-union-traversals': (g) => g.union(Anon.out(), Anon.in_()),
  'source-union-list': (g) => g.union([Anon.out(), Anon.in_()]),
  'source-with-string': (g) => g.with_('a').V(),
  'source-with-multilabel': (g) => g.with_('multilabel').V(),
  'source-with-multilabel-once': (g) =>
      g.with_('multilabel').with_('batchSize', 1).V(),
  'source-with-singlelabel': (g) => g.with_('singlelabel').V(),
  'source-with-string-object': (g) => g.with_('a', 1).V(),
  'source-with-string-null': (g) => g.with_('a', null).V(),
  'source-withBulk-boolean': (g) => g.withBulk(true).V(),
  'source-withComputer-none': (g) => g.withComputer().V(),
  'source-withComputer-workers': (g) => g.withComputer(workers: 2).V(),
  'source-withComputer-fields': (g) => g
      .withComputer(
        workers: 2,
        persist: 'VERTEX_PROPERTIES',
        result: 'NEW',
        vertices: Anon.hasLabel('person'),
        edges: Anon.bothE(),
        configuration: {'a': 1},
      )
      .V(),
  'source-withPath-none': (g) => g.withPath().V(),
  'source-withSack-object': (g) => g.withSack(1).V(),
  'source-withSack-null': (g) => g.withSack(null).V(),
  'source-withSack-object-operator': (g) => g.withSack(1, Operator.sum).V(),
  'source-withSideEffect-string-object': (g) => g.withSideEffect('a', 1).V(),
  'source-withSideEffect-string-null': (g) => g.withSideEffect('a', null).V(),
  'source-withSideEffect-string-object-operator': (g) =>
      g.withSideEffect('a', 1, Operator.sum).V(),
  'source-withStrategies-strategies': (g) =>
      g.withStrategies(ReadOnlyStrategy(), ReadOnlyStrategy()).V(),
  'source-withStrategies-vertexProgram': (g) =>
      g.withStrategies(VertexProgramStrategy()).V(),
  'source-withStrategies-list': (g) =>
      g.withStrategies([ReadOnlyStrategy(), ReadOnlyStrategy()]).V(),
  'source-withoutStrategies-classes': (g) =>
      g.withoutStrategies(ReadOnlyStrategy, ReadOnlyStrategy).V(),
  'source-withoutStrategies-list': (g) =>
      g.withoutStrategies([ReadOnlyStrategy, ReadOnlyStrategy]).V(),
  'traversal-E-objects': (g) => g.V().E(1, 1),
  'traversal-E-traversal': (g) => g.V().E(Anon.out()),
  'traversal-V-objects': (g) => g.V().V(1, 1),
  'traversal-V-traversal': (g) => g.V().V(Anon.out()),
  'traversal-addE-string': (g) => g.V().addE('a'),
  'traversal-addE-traversal': (g) => g.V().addE(Anon.out()),
  'traversal-addV-none': (g) => g.V().addV(),
  'traversal-addV-strings': (g) => g.V().addV(['a', 'b', 'c']),
  'traversal-addV-traversals': (g) =>
      g.V().addV([Anon.out(), Anon.out(), Anon.in_()]),
  'traversal-addLabel-strings': (g) => g.V().addLabel('a', 'b', 'c'),
  'traversal-addLabel-list': (g) => g.V().addLabel(['a', 'b', 'c', 'd']),
  'traversal-addLabel-traversals': (g) =>
      g.V().addLabel(Anon.out(), Anon.out(), Anon.in_()),
  'traversal-dropLabel-strings': (g) => g.V().dropLabel('a', 'b', 'c'),
  'traversal-dropLabel-list': (g) => g.V().dropLabel(['a', 'b', 'c', 'd']),
  'traversal-dropLabel-traversals': (g) =>
      g.V().dropLabel(Anon.out(), Anon.out(), Anon.in_()),
  'traversal-dropLabels-none': (g) => g.V().dropLabels(),
  'traversal-aggregate-string': (g) => g.V().aggregate('a'),
  'traversal-all-predicate': (g) => g.V().all(P.gt(1)),
  'traversal-and-traversals': (g) => g.V().and(Anon.out(), Anon.in_()),
  'traversal-any-predicate': (g) => g.V().any(P.gt(1)),
  'traversal-as-strings': (g) => g.V().as('a', 'b', 'c'),
  'traversal-asBool-none': (g) => g.V().asBool(),
  'traversal-asDate-none': (g) => g.V().asDate(),
  'traversal-asNumber-none': (g) => g.V().asNumber(),
  'traversal-asNumber-gtype': (g) => g.V().asNumber(GType.int),
  'traversal-asNumber-number': (g) => g.V().asNumber(GType.number),
  'traversal-asString-none': (g) => g.V().asString(),
  'traversal-asString-scope': (g) => g.V().asString(Scope.local),
  'traversal-barrier-none': (g) => g.V().barrier(),
  'traversal-barrier-consumer': (g) => g.V().barrier(Barrier.normSack),
  'traversal-barrier-int': (g) => g.V().barrier(1),
  'traversal-both-none': (g) => g.V().both(),
  'traversal-both-strings': (g) => g.V().both('a', 'b'),
  'traversal-bothE-none': (g) => g.V().bothE(),
  'traversal-bothE-strings': (g) => g.V().bothE('a', 'b'),
  'traversal-bothV-none': (g) => g.V().bothV(),
  'traversal-branch-traversal': (g) => g.V().branch(Anon.out()),
  'traversal-by-none': (g) => g.V().order().by(),
  'traversal-by-comparator': (g) => g.V().order().by(Order.desc),
  'traversal-by-function-comparator': (g) => g.V().order().by(T.id, Order.desc),
  'traversal-by-function': (g) => g.V().order().by(T.id),
  'traversal-by-order': (g) => g.V().order().by(Order.desc),
  'traversal-by-string': (g) => g.V().order().by('a'),
  'traversal-by-string-comparator': (g) => g.V().order().by('a', Order.desc),
  'traversal-by-t': (g) => g.V().order().by(T.id),
  'traversal-by-traversal': (g) => g.V().order().by(Anon.out()),
  'traversal-by-traversal-comparator': (g) =>
      g.V().order().by(Anon.out(), Order.desc),
  'traversal-call-string': (g) => g.V().call('a'),
  'traversal-call-string-map': (g) => g.V().call('a', {'a': 1}),
  'traversal-call-string-map-traversal': (g) =>
      g.V().call('a', {'a': 1}, Anon.out()),
  'traversal-call-string-traversal': (g) => g.V().call('a', Anon.out()),
  'traversal-cap-strings': (g) => g.V().cap('a', 'b', 'c'),
  'traversal-choose-function': (g) => g.V().choose(T.id),
  'traversal-choose-p-traversal': (g) => g.V().choose(P.gt(1), Anon.out()),
  'traversal-choose-p-traversal-traversal': (g) =>
      g.V().choose(P.gt(1), Anon.out(), Anon.out()),
  'traversal-choose-predicate-traversal': (g) =>
      g.V().choose(P.gt(1), Anon.out()),
  'traversal-choose-predicate-traversal-traversal': (g) =>
      g.V().choose(P.gt(1), Anon.out(), Anon.out()),
  'traversal-choose-t': (g) => g.V().choose(T.id),
  'traversal-choose-traversal-traversal': (g) =>
      g.V().choose(Anon.out(), Anon.out()),
  'traversal-choose-traversal-traversal-traversal': (g) =>
      g.V().choose(Anon.out(), Anon.out(), Anon.out()),
  'traversal-choose-traversal': (g) => g.V().choose(Anon.out()),
  'traversal-coalesce-traversals': (g) =>
      g.V().coalesce(Anon.out(), Anon.in_()),
  'traversal-coin-double': (g) => g.V().coin(0.5),
  'traversal-combine-object': (g) => g.V().combine(1),
  'traversal-concat-strings': (g) => g.V().concat('a', 'b'),
  'traversal-concat-traversals': (g) =>
      g.V().concat(Anon.out(), Anon.out(), Anon.in_()),
  'traversal-conjoin-string': (g) => g.V().conjoin('a'),
  'traversal-connectedComponent-none': (g) => g.V().connectedComponent(),
  'traversal-constant-object': (g) => g.V().constant(1),
  'traversal-count-none': (g) => g.V().count(),
  'traversal-count-scope': (g) => g.V().count(Scope.local),
  'traversal-cyclicPath-none': (g) => g.V().cyclicPath(),
  'traversal-dateAdd-dt-int': (g) => g.V().dateAdd(DT.day, 1),
  'traversal-dateDiff-date': (g) => g.V().dateDiff(DateTime.utc(1970)),
  'traversal-dateDiff-offsetdatetime': (g) =>
      g.V().dateDiff(DateTime.utc(2020)),
  'traversal-dateDiff-traversal': (g) => g.V().dateDiff(Anon.out()),
  'traversal-dedup-scope-strings': (g) => g.V().dedup(Scope.local, 'a', 'b'),
  'traversal-dedup-strings': (g) => g.V().dedup('a', 'b'),
  'traversal-difference-object': (g) => g.V().difference(1),
  'traversal-discard-none': (g) => g.V().discard(),
  'traversal-disjunct-object': (g) => g.V().disjunct(1),
  'traversal-drop-none': (g) => g.V().drop(),
  'traversal-element-none': (g) => g.V().element(),
  'traversal-elementMap-strings': (g) => g.V().elementMap('a', 'b'),
  'traversal-elementMap-list': (g) => g.V().elementMap(['a', 'b']),
  'traversal-emit-none': (g) => g.V().emit(),
  'traversal-emit-predicate': (g) => g.V().emit(P.gt(1)),
  'traversal-emit-traversal': (g) => g.V().emit(Anon.out()),
  'traversal-fail-none': (g) => g.V().fail(),
  'traversal-fail-string': (g) => g.V().fail('a'),
  'traversal-filter-predicate': (g) => g.V().filter(P.gt(1)),
  'traversal-filter-traversal': (g) => g.V().filter(Anon.out()),
  'traversal-flatMap-traversal': (g) => g.V().flatMap(Anon.out()),
  'traversal-fold-none': (g) => g.V().fold(),
  'traversal-fold-object-bifunction': (g) => g.V().fold(1, Operator.sum),
  'traversal-format-string': (g) => g.V().format('a'),
  'traversal-from-string': (g) => g.addE('x').from('a'),
  'traversal-from-traversal': (g) => g.addE('x').from(Anon.out()),
  'traversal-group-none': (g) => g.V().group(),
  'traversal-group-string': (g) => g.V().group('a'),
  'traversal-groupCount-none': (g) => g.V().groupCount(),
  'traversal-groupCount-string': (g) => g.V().groupCount('a'),
  'traversal-has-string': (g) => g.V().has('a'),
  'traversal-has-string-object': (g) => g.V().has('a', 1),
  'traversal-has-string-predicate': (g) => g.V().has('a', P.gt(1)),
  'traversal-has-string-predicate-and': (g) =>
      g.V().has('age', P.gt(1).and(P.lt(3))),
  'traversal-has-string-predicate-not': (g) => g.V().has('age', P.not(P.eq(1))),
  'traversal-has-string-textp-or': (g) =>
      g.V().has('name', TextP.containing('a').or(TextP.endingWith('b'))),
  'traversal-has-string-string-object': (g) => g.V().has('a', 'b', 1),
  'traversal-has-string-string-predicate': (g) => g.V().has('a', 'b', P.gt(1)),
  'traversal-has-string-string-traversal': (g) =>
      g.V().has('a', 'b', Anon.out()),
  'traversal-has-string-traversal': (g) => g.V().has('a', Anon.out()),
  'traversal-has-token-object': (g) => g.V().has(T.id, 1),
  'traversal-has-token-predicate': (g) => g.V().has(T.id, P.gt(1)),
  'traversal-has-token-traversal': (g) => g.V().has(T.id, Anon.out()),
  'traversal-hasId-objects': (g) => g.V().hasId(1, 1, 1),
  'traversal-hasId-predicate': (g) => g.V().hasId(P.gt(1)),
  'traversal-hasKey-predicate': (g) => g.V().hasKey(P.eq('a')),
  'traversal-hasKey-strings': (g) => g.V().hasKey('a', 'b', 'c'),
  'traversal-hasKey-traversal': (g) => g.V().hasKey(Anon.out()),
  'traversal-hasLabel-predicate': (g) => g.V().hasLabel(P.eq('a')),
  'traversal-hasLabel-strings': (g) => g.V().hasLabel('a', 'b', 'c'),
  'traversal-hasLabel-traversal': (g) => g.V().hasLabel(Anon.out()),
  'traversal-hasNot-string': (g) => g.V().hasNot('a'),
  'traversal-hasValue-objects': (g) => g.V().hasValue(1, 1, 1),
  'traversal-hasValue-predicate': (g) => g.V().hasValue(P.gt(1)),
  'traversal-hasValue-traversal': (g) => g.V().hasValue(Anon.out()),
  'traversal-id-none': (g) => g.V().id(),
  'traversal-identity-none': (g) => g.V().identity(),
  'traversal-in-none': (g) => g.V().in_(),
  'traversal-in-strings': (g) => g.V().in_('a', 'b'),
  'traversal-inE-none': (g) => g.V().inE(),
  'traversal-inE-strings': (g) => g.V().inE('a', 'b'),
  'traversal-inV-none': (g) => g.V().inV(),
  'traversal-index-none': (g) => g.V().index(),
  'traversal-inject-objects': (g) => g.V().inject(1, 1),
  'traversal-intersect-object': (g) => g.V().intersect(1),
  'traversal-is-object': (g) => g.V().is_(1),
  'traversal-is-predicate': (g) => g.V().is_(P.gt(1)),
  'traversal-key-none': (g) => g.V().key(),
  'traversal-lTrim-none': (g) => g.V().lTrim(),
  'traversal-lTrim-scope': (g) => g.V().lTrim(Scope.local),
  // ignore: deprecated_member_use_from_same_package
  'traversal-label-none': (g) => g.V().label(),
  'traversal-labels-none': (g) => g.V().labels(),
  'traversal-length-none': (g) => g.V().length(),
  'traversal-length-scope': (g) => g.V().length(Scope.local),
  'traversal-limit-scope-long': (g) => g.V().limit(Scope.local, 1),
  'traversal-limit-long': (g) => g.V().limit(1),
  'traversal-local-traversal': (g) => g.V().local(Anon.out()),
  'traversal-loops-none': (g) => g.V().loops(),
  'traversal-loops-string': (g) => g.V().loops('a'),
  'traversal-map-traversal': (g) => g.V().map(Anon.out()),
  'traversal-match-string': (g) => g.V().match('MATCH (n) RETURN n'),
  'traversal-match-string-map': (g) =>
      g.V().match('MATCH (n) RETURN n', {'a': 1}),
  'traversal-match-traversals': (g) =>
      g.V().match(Anon.as('a').out().as('b'), Anon.as('b').in_().as('c')),
  'traversal-match-traversal': (g) => g.V().match(Anon.as('a').out().as('b')),
  'traversal-math-string': (g) => g.V().math('a'),
  'traversal-max-none': (g) => g.V().max(),
  'traversal-max-scope': (g) => g.V().max(Scope.local),
  'traversal-mean-none': (g) => g.V().mean(),
  'traversal-mean-scope': (g) => g.V().mean(Scope.local),
  'traversal-merge-object': (g) => g.V().merge(1),
  'traversal-mergeE-none': (g) => g.V().mergeE(),
  'traversal-mergeE-map': (g) => g.V().mergeE({'a': 1}),
  'traversal-mergeE-traversal': (g) => g.V().mergeE(Anon.out()),
  'traversal-mergeV-none': (g) => g.V().mergeV(),
  'traversal-mergeV-map': (g) => g.V().mergeV({'a': 1}),
  'traversal-mergeV-traversal': (g) => g.V().mergeV(Anon.out()),
  'traversal-min-none': (g) => g.V().min(),
  'traversal-min-scope': (g) => g.V().min(Scope.local),
  'traversal-none-predicate': (g) => g.V().none(P.gt(1)),
  'traversal-not-traversal': (g) => g.V().not(Anon.out()),
  'traversal-option-m-map': (g) =>
      g.V().choose(Anon.out()).option(Merge.onCreate, {'a': 1}),
  'traversal-option-m-traversal': (g) =>
      g.V().choose(Anon.out()).option(1, Anon.out()),
  'traversal-option-merge-map-cardinality': (g) =>
      g.mergeV(null).option(Merge.onCreate, {'a': 1}, Cardinality.list),
  'traversal-option-traversal': (g) =>
      g.V().branch(Anon.out()).option(Anon.out()),
  'traversal-optional-traversal': (g) => g.V().optional(Anon.out()),
  'traversal-or-traversals': (g) => g.V().or(Anon.out(), Anon.in_()),
  'traversal-order-none': (g) => g.V().order(),
  'traversal-order-scope': (g) => g.V().order(Scope.local),
  'traversal-otherV-none': (g) => g.V().otherV(),
  'traversal-out-none': (g) => g.V().out(),
  'traversal-outE-none': (g) => g.V().outE(),
  'traversal-outE-strings': (g) => g.V().outE('a', 'b'),
  'traversal-outV-none': (g) => g.V().outV(),
  'traversal-pageRank-none': (g) => g.V().pageRank(),
  'traversal-pageRank-double': (g) => g.V().pageRank(0.5),
  'traversal-path-none': (g) => g.V().path(),
  'traversal-peerPressure-none': (g) => g.V().peerPressure(),
  'traversal-product-object': (g) => g.V().product(1),
  'traversal-profile-none': (g) => g.V().profile(),
  'traversal-profile-string': (g) => g.V().profile('a'),
  'traversal-project-strings': (g) => g.V().project('a', 'b', 'c'),
  'traversal-properties-strings': (g) => g.V().properties('a', 'b'),
  'traversal-property-map': (g) => g.V().property({'a': 1}),
  'traversal-property-objects': (g) => g.V().property(1, 1, 1, 1),
  'traversal-property-traversal': (g) => g.V().property(Anon.out()),
  'traversal-property-cardinality-objects': (g) =>
      g.V().property(Cardinality.list, 1, 1, 1, 1),
  'traversal-propertyMap-strings': (g) => g.V().propertyMap('a', 'b'),
  'traversal-propertyMap-list': (g) => g.V().propertyMap(['a', 'b']),
  'traversal-rTrim-none': (g) => g.V().rTrim(),
  'traversal-rTrim-scope': (g) => g.V().rTrim(Scope.local),
  'traversal-range-scope-long-long': (g) => g.V().range(Scope.local, 1, 1),
  'traversal-range-long-long': (g) => g.V().range(1, 1),
  'traversal-read-none': (g) => g.io('a.json').read(),
  'traversal-repeat-string-traversal': (g) => g.V().repeat('a', Anon.out()),
  'traversal-repeat-traversal': (g) => g.V().repeat(Anon.out()),
  'traversal-replace-scope-string-string': (g) =>
      g.V().replace(Scope.local, 'a', 'b'),
  'traversal-replace-string-string': (g) => g.V().replace('a', 'b'),
  'traversal-reverse-none': (g) => g.V().reverse(),
  'traversal-sack-none': (g) => g.V().sack(),
  'traversal-sack-bifunction': (g) => g.V().sack(Operator.sum),
  'traversal-sample-scope-int': (g) => g.V().sample(Scope.local, 1),
  'traversal-sample-int': (g) => g.V().sample(1),
  'traversal-select-column': (g) => g.V().select(Column.keys),
  'traversal-select-column-values': (g) => g.V().select(Column.values_),
  'traversal-select-pop-string': (g) => g.V().select(Pop.last, 'a'),
  'traversal-select-pop-traversal': (g) => g.V().select(Pop.last, Anon.out()),
  'traversal-select-string': (g) => g.V().select('a'),
  'traversal-select-strings': (g) => g.V().select('a', 'b', 'c', 'd'),
  'traversal-select-traversal': (g) => g.V().select(Anon.out()),
  'traversal-shortestPath-none': (g) => g.V().identity().shortestPath(),
  'traversal-sideEffect-traversal': (g) => g.V().sideEffect(Anon.out()),
  'traversal-simplePath-none': (g) => g.V().simplePath(),
  'traversal-skip-scope-long': (g) => g.V().skip(Scope.local, 1),
  'traversal-skip-long': (g) => g.V().skip(1),
  'traversal-split-scope-string': (g) => g.V().split(Scope.local, 'a'),
  'traversal-split-string': (g) => g.V().split('a'),
  'traversal-subgraph-string': (g) => g.V().subgraph('a'),
  'traversal-substring-scope-int': (g) => g.V().substring(Scope.local, 1),
  'traversal-substring-scope-int-int': (g) =>
      g.V().substring(Scope.local, 1, 1),
  'traversal-substring-int': (g) => g.V().substring(1),
  'traversal-substring-int-int': (g) => g.V().substring(1, 1),
  'traversal-sum-none': (g) => g.V().sum(),
  'traversal-sum-scope': (g) => g.V().sum(Scope.local),
  'traversal-tail-none': (g) => g.V().tail(),
  'traversal-tail-scope': (g) => g.V().tail(Scope.local),
  'traversal-tail-scope-long': (g) => g.V().tail(Scope.local, 1),
  'traversal-tail-long': (g) => g.V().tail(1),
  'traversal-timeLimit-long': (g) => g.V().timeLimit(1),
  'traversal-times-int': (g) => g.V().times(1),
  'traversal-to-direction': (g) => g.V().to(Direction.out),
  'traversal-to-direction-strings': (g) => g.V().to(Direction.out, 'a', 'b'),
  'traversal-to-string': (g) => g.addE('x').to('a'),
  'traversal-to-traversal': (g) => g.addE('x').to(Anon.out()),
  'traversal-toE-direction': (g) => g.V().toE(Direction.out),
  'traversal-toE-direction-strings': (g) => g.V().toE(Direction.out, 'a', 'b'),
  'traversal-toLower-none': (g) => g.V().toLower(),
  'traversal-toLower-scope': (g) => g.V().toLower(Scope.local),
  'traversal-toUpper-none': (g) => g.V().toUpper(),
  'traversal-toUpper-scope': (g) => g.V().toUpper(Scope.local),
  'traversal-toV-direction': (g) => g.V().toV(Direction.out),
  'traversal-tree-none': (g) => g.V().tree(),
  'traversal-tree-string': (g) => g.V().tree('a'),
  'traversal-trim-none': (g) => g.V().trim(),
  'traversal-trim-scope': (g) => g.V().trim(Scope.local),
  'traversal-unfold-none': (g) => g.V().unfold(),
  'traversal-union-traversals': (g) => g.V().union(Anon.out(), Anon.in_()),
  'traversal-until-predicate': (g) => g.V().until(P.gt(1)),
  'traversal-until-traversal': (g) => g.V().until(Anon.out()),
  'traversal-value-none': (g) => g.V().value(),
  'traversal-valueMap-strings': (g) => g.V().valueMap('a', 'b'),
  'traversal-valueMap-boolean-strings': (g) => g.V().valueMap(true, 'a', 'b'),
  'traversal-valueMap-list': (g) => g.V().valueMap(['a', 'b']),
  'traversal-valueMap-boolean-list': (g) => g.V().valueMap(true, ['a', 'b']),
  'traversal-values-strings': (g) => g.V().values('a', 'b'),
  'traversal-where-predicate': (g) => g.V().where(P.eq('a')),
  'traversal-where-string-predicate': (g) => g.V().where('a', P.eq('a')),
  'traversal-where-traversal': (g) => g.V().where(Anon.out()),
  'traversal-with-string': (g) => g.V().with_('a'),
  'traversal-with-string-object': (g) => g.V().with_('a', 1),
  'traversal-write-none': (g) => g.io('a.json').write(),
  'traversal-out-string': (g) => g.V().out('a'),
  'traversal-from-vertex': (g) =>
      g.addE('x').from(Vertex(1, labels: const ['v'])),
  'traversal-to-vertex': (g) => g
      .addE('x')
      .from(Vertex(1, labels: const ['v']))
      .to(Vertex(1, labels: const ['v'])),
  'traversal-hasValue-list': (g) => g.V().properties().hasValue([1, 2]),
  'traversal-has-string-null': (g) => g.V().has('a', null),
  'traversal-has-string-string-null': (g) => g.V().has('a', 'b', null),
  'traversal-hasId-null': (g) => g.V().hasId(1, null),
  'traversal-hasKey-null': (g) => g.V().hasKey('a', null),
  'traversal-hasLabel-null': (g) => g.V().hasLabel('a', null),
  'traversal-hasValue-null': (g) => g.V().hasValue(1, null),
  'traversal-out-null': (g) => g.V().out(null),
  'traversal-in-null': (g) => g.V().in_(null),
  'traversal-both-null': (g) => g.V().both(null),
  'traversal-outE-null': (g) => g.V().outE(null),
  'traversal-inE-null': (g) => g.V().inE(null),
  'traversal-bothE-null': (g) => g.V().bothE(null),
  'traversal-dedup-null': (g) => g.V().dedup(null),
  'traversal-dedup-scope-null': (g) => g.V().dedup(Scope.local, null),
  'traversal-to-direction-null': (g) => g.V().to(Direction.out, null),
  'traversal-toE-direction-null': (g) => g.V().toE(Direction.out, null),
  'traversal-V-null': (g) => g.V().V(null),
  'traversal-E-null': (g) => g.V().E(null),
  'traversal-mergeV-null': (g) => g.V().mergeV(null),
  'traversal-mergeE-null': (g) => g.V().mergeE(null),
  'traversal-property-null': (g) => g.V().property('a', null),
  'traversal-property-cardinality-null': (g) =>
      g.V().property(Cardinality.list, 'a', null),
  'traversal-concat-null': (g) => g.V().concat(null),
  'traversal-elementMap-null': (g) => g.V().elementMap(null),
  'traversal-fold-null-bifunction': (g) => g.V().fold(null, Operator.sum),
  'traversal-project-null': (g) => g.V().project('a', null),
  'traversal-properties-null': (g) => g.V().properties(null),
  'traversal-propertyMap-null': (g) => g.V().propertyMap(null),
  'traversal-replace-scope-string-null': (g) =>
      g.V().replace(Scope.local, 'a', null),
  'traversal-select-pop-strings': (g) =>
      g.V().select(Pop.last, ['a', 'b', 'c', 'd']),
  'traversal-select-strings-null': (g) => g.V().select('a', 'b', null),
  'traversal-split-scope-null': (g) => g.V().split(Scope.local, null),
  'traversal-valueMap-null': (g) => g.V().valueMap(null),
  'traversal-valueMap-boolean-null': (g) => g.V().valueMap(true, null),
  'traversal-values-null': (g) => g.V().values(null),
  'traversal-as-list': (g) => g.V().as('a', ['b', 'c', 'd']),
  'traversal-as-null': (g) => g.V().as('a', null),
  'traversal-cap-list': (g) => g.V().cap('a', ['b', 'c', 'd']),
  'traversal-cap-null': (g) => g.V().cap('a', null),
  'traversal-inject-null': (g) => g.V().inject(null),
  'traversal-option-m-null': (g) =>
      g.V().choose(Anon.out()).option(Merge.onCreate, null),
  'traversal-with-string-null': (g) => g.V().with_('a', null),
  'traversal-with-shortestPath-target': (g) =>
      g.V().identity().shortestPath().with_(ShortestPath.target, Anon.hasId(1)),
  'p-between': (g) => g.V().is_(P.between(1, 2)),
  'p-between-null': (g) => g.V().is_(P.between(1, null)),
  'p-inside': (g) => g.V().is_(P.inside(1, 2)),
  'p-outside': (g) => g.V().is_(P.outside(1, 2)),
  'p-not': (g) => g.V().is_(P.not(P.gt(1))),
  'p-typeOf-gtype': (g) => g.V().is_(P.typeOf(GType.int)),
  'p-typeOf-string': (g) => g.V().is_(P.typeOf('INT')),
  'p-eq': (g) => g.V().is_(P.eq(1)),
  'p-eq-null': (g) => g.V().is_(P.eq(null)),
  'p-eq-traversal': (g) => g.V().is_(P.eq(Anon.out())),
  'p-neq': (g) => g.V().is_(P.neq(1)),
  'p-neq-null': (g) => g.V().is_(P.neq(null)),
  'p-neq-traversal': (g) => g.V().is_(P.neq(Anon.out())),
  'p-gt': (g) => g.V().is_(P.gt(1)),
  'p-gt-null': (g) => g.V().is_(P.gt(null)),
  'p-gt-traversal': (g) => g.V().is_(P.gt(Anon.out())),
  'p-gte': (g) => g.V().is_(P.gte(1)),
  'p-gte-null': (g) => g.V().is_(P.gte(null)),
  'p-gte-traversal': (g) => g.V().is_(P.gte(Anon.out())),
  'p-lt': (g) => g.V().is_(P.lt(1)),
  'p-lt-null': (g) => g.V().is_(P.lt(null)),
  'p-lt-traversal': (g) => g.V().is_(P.lt(Anon.out())),
  'p-lte': (g) => g.V().is_(P.lte(1)),
  'p-lte-null': (g) => g.V().is_(P.lte(null)),
  'p-lte-traversal': (g) => g.V().is_(P.lte(Anon.out())),
  'p-within-collection': (g) => g.V().is_(P.within([1, 2])),
  'p-within-values': (g) => g.V().is_(P.within(1, 2)),
  'p-within-traversal': (g) => g.V().is_(P.within(Anon.out())),
  'p-within-traversals': (g) => g.V().is_(P.within(Anon.out(), Anon.in_())),
  'p-without-collection': (g) => g.V().is_(P.without([1, 2])),
  'p-without-values': (g) => g.V().is_(P.without(1, 2)),
  'p-without-traversal': (g) => g.V().is_(P.without(Anon.out())),
  'p-without-traversals': (g) => g.V().is_(P.without(Anon.out(), Anon.in_())),
  'textp-containing': (g) => g.V().has('a', TextP.containing('a')),
  'textp-containing-traversal': (g) =>
      g.V().has('name', TextP.containing(Anon.values('name'))),
  'textp-notContaining': (g) => g.V().has('a', TextP.notContaining('a')),
  'textp-notContaining-traversal': (g) =>
      g.V().has('name', TextP.notContaining(Anon.constant('m'))),
  'textp-startingWith': (g) => g.V().has('a', TextP.startingWith('a')),
  'textp-startingWith-traversal': (g) =>
      g.V().has('name', TextP.startingWith(Anon.constant('m'))),
  'textp-notStartingWith': (g) => g.V().has('a', TextP.notStartingWith('a')),
  'textp-notStartingWith-traversal': (g) =>
      g.V().has('name', TextP.notStartingWith(Anon.constant('m'))),
  'textp-endingWith': (g) => g.V().has('a', TextP.endingWith('a')),
  'textp-endingWith-traversal': (g) =>
      g.V().has('name', TextP.endingWith(Anon.constant('m'))),
  'textp-notEndingWith': (g) => g.V().has('a', TextP.notEndingWith('a')),
  'textp-notEndingWith-traversal': (g) =>
      g.V().has('name', TextP.notEndingWith(Anon.constant('m'))),
  'textp-regex': (g) => g.V().has('a', TextP.regex('a')),
  'textp-notRegex': (g) => g.V().has('a', TextP.notRegex('a')),
  'traversal-addE-gvalue': (g) => g.V().addE(GValue('x0', 'a')),
  'traversal-addV-gvalue': (g) => g.V().addV(GValue('x0', 'a')),
  'traversal-both-gvalues': (g) =>
      g.V().both(GValue('x0', 'a'), GValue('x1', 'b')),
  'traversal-bothE-gvalues': (g) =>
      g.V().bothE(GValue('x0', 'a'), GValue('x1', 'b')),
  'traversal-call-string-gvalue': (g) =>
      g.V().call('a', GValue('x0', {'a': 1})),
  'traversal-call-string-gvalue-traversal': (g) =>
      g.V().call('a', GValue('x0', {'a': 1}), Anon.out()),
  'traversal-has-gvalue-string-object': (g) =>
      g.V().has(GValue('x0', 'a'), 'a', 1),
  'traversal-has-gvalue-string-predicate': (g) =>
      g.V().has(GValue('x0', 'a'), 'a', P.gt(1)),
  'traversal-hasLabel-gvalues': (g) =>
      g.V().hasLabel(GValue('x0', 'a'), GValue('x1', 'b'), GValue('x2', 'c')),
  'traversal-in-gvalues': (g) =>
      g.V().in_(GValue('x0', 'a'), GValue('x1', 'b')),
  'traversal-inE-gvalues': (g) =>
      g.V().inE(GValue('x0', 'a'), GValue('x1', 'b')),
  'traversal-limit-gvalue': (g) => g.V().limit(GValue('x0', 1)),
  'traversal-limit-scope-gvalue': (g) =>
      g.V().limit(Scope.local, GValue('x0', 1)),
  'traversal-mergeE-gvalue': (g) => g.V().mergeE(GValue('x0', {'a': 1})),
  'traversal-mergeV-gvalue': (g) => g.V().mergeV(GValue('x0', {'a': 1})),
  'traversal-option-m-gvalue': (g) =>
      g.V().choose(Anon.out()).option(Merge.onCreate, GValue('x0', {'a': 1})),
  'traversal-out-gvalues': (g) =>
      g.V().out(GValue('x0', 'a'), GValue('x1', 'b')),
  'traversal-outE-gvalues': (g) =>
      g.V().outE(GValue('x0', 'a'), GValue('x1', 'b')),
  'traversal-range-gvalues': (g) =>
      g.V().range(GValue('x0', 1), GValue('x1', 2)),
  'traversal-range-scope-gvalues': (g) =>
      g.V().range(Scope.local, GValue('x0', 1), GValue('x1', 2)),
  'traversal-skip-gvalue': (g) => g.V().skip(GValue('x0', 1)),
  'traversal-skip-scope-gvalue': (g) =>
      g.V().skip(Scope.local, GValue('x0', 1)),
  'traversal-tail-gvalue': (g) => g.V().tail(GValue('x0', 1)),
  'traversal-tail-scope-gvalue': (g) =>
      g.V().tail(Scope.local, GValue('x0', 1)),
  'traversal-to-direction-gvalues': (g) =>
      g.V().to(Direction.out, GValue('x0', 'a'), GValue('x1', 'b')),
  'traversal-toE-direction-gvalues': (g) =>
      g.V().toE(Direction.out, GValue('x0', 'a'), GValue('x1', 'b')),
  'source-addE-gvalue': (g) => g.addE(GValue('x0', 'a')),
  'source-addV-gvalue': (g) => g.addV(GValue('x0', 'a')),
  'source-call-string-gvalue': (g) => g.call('a', GValue('x0', {'a': 1})),
  'source-call-string-gvalue-traversal': (g) =>
      g.call('a', GValue('x0', {'a': 1}), Anon.out()),
  'source-mergeE-gvalue': (g) => g.mergeE(GValue('x0', {'a': 1})),
  'source-mergeV-gvalue': (g) => g.mergeV(GValue('x0', {'a': 1})),
  'p-between-gvalues': (g) =>
      g.V().is_(P.between(GValue('x0', 1), GValue('x1', 2))),
  'p-eq-gvalue': (g) => g.V().is_(P.eq(GValue('x0', 1))),
  'p-eq-gvalue-has': (g) => g.V().has('age', P.eq(GValue('x', 29))),
  'p-gt-gvalue': (g) => g.V().is_(P.gt(GValue('x0', 1))),
  'p-gte-gvalue': (g) => g.V().is_(P.gte(GValue('x0', 1))),
  'p-inside-gvalues': (g) =>
      g.V().is_(P.inside(GValue('x0', 1), GValue('x1', 2))),
  'p-lt-gvalue': (g) => g.V().is_(P.lt(GValue('x0', 1))),
  'p-lte-gvalue': (g) => g.V().is_(P.lte(GValue('x0', 1))),
  'p-neq-gvalue': (g) => g.V().is_(P.neq(GValue('x0', 1))),
  'p-outside-gvalues': (g) =>
      g.V().is_(P.outside(GValue('x0', 1), GValue('x1', 2))),
  'p-within-gvalues': (g) =>
      g.V().is_(P.within(GValue('x0', 1), GValue('x1', 2))),
  'p-without-gvalues': (g) =>
      g.V().is_(P.without(GValue('x0', 1), GValue('x1', 2))),
  'textp-containing-gvalue': (g) =>
      g.V().has('a', TextP.containing(GValue('x0', 'a'))),
  'textp-containing-gvalue-name': (g) =>
      g.V().has('name', TextP.containing(GValue('x', 'ar'))),
  'textp-endingWith-gvalue': (g) =>
      g.V().has('a', TextP.endingWith(GValue('x0', 'a'))),
  'textp-notContaining-gvalue': (g) =>
      g.V().has('a', TextP.notContaining(GValue('x0', 'a'))),
  'textp-notEndingWith-gvalue': (g) =>
      g.V().has('a', TextP.notEndingWith(GValue('x0', 'a'))),
  'textp-notRegex-gvalue': (g) =>
      g.V().has('a', TextP.notRegex(GValue('x0', 'a'))),
  'textp-notStartingWith-gvalue': (g) =>
      g.V().has('a', TextP.notStartingWith(GValue('x0', 'a'))),
  'textp-regex-gvalue': (g) => g.V().has('a', TextP.regex(GValue('x0', 'a'))),
  'textp-startingWith-gvalue': (g) =>
      g.V().has('a', TextP.startingWith(GValue('x0', 'a'))),
  ...anonCorpusCases,
};

/// The non-comment, non-blank lines of [file], split into columns.
List<List<String>> readTsv(String file) => [
  for (final line in File(file).readAsLinesSync())
    if (line.isNotEmpty && !line.startsWith('#')) line.split('\t'),
];

/// A row of render-corpus.tsv.
class CorpusRow {
  final String javaClass;
  final String overload;
  final String caseId;
  final String dart;

  /// The parameters the gremlin uses, as gremlin-dart renders them, or ''.
  final String parameters;

  CorpusRow(
    this.javaClass,
    this.overload,
    this.caseId,
    this.dart, [
    this.parameters = '',
  ]);

  String get key => '$javaClass\t$overload';
}

/// A row of exclusions.tsv.
class ExclusionRow {
  final String javaClass;
  final String overload;
  final String kind;
  final String ownerOrEvidence;

  ExclusionRow(this.javaClass, this.overload, this.kind, this.ownerOrEvidence);

  String get key => '$javaClass\t$overload';
}

List<CorpusRow> parseCorpus(List<List<String>> rows) => [
  for (final cols in rows)
    if (cols.length == 5 || cols.length == 6)
      CorpusRow(
        cols[0],
        cols[1],
        cols[2],
        cols[3],
        cols.length == 6 ? cols[5] : '',
      )
    else
      throw FormatException('corpus row needs 5 or 6 columns', cols.join('\t')),
];

List<ExclusionRow> parseExclusions(List<List<String>> rows) => [
  for (final cols in rows)
    if (cols.length == 4)
      ExclusionRow(cols[0], cols[1], cols[2], cols[3])
    else
      throw FormatException('exclusion row needs 4 columns', cols.join('\t')),
];

/// Problems with one exclusion row: an unknown kind, a permanent row without
/// evidence or a temporary row whose owner is not accepted.
String? exclusionProblem(ExclusionRow row) {
  switch (row.kind) {
    case 'permanent':
      return row.ownerOrEvidence.trim().isEmpty ? 'no evidence' : null;
    case 'temporary':
      final owner = row.ownerOrEvidence;
      return allowedExclusionOwners.contains(owner) ||
              _jiraOwner.hasMatch(owner)
          ? null
          : 'unknown owner $owner';
    default:
      return 'unknown kind ${row.kind}';
  }
}

/// Overloads of [overloads] with no corpus row and no exclusion, with both, or
/// listed twice in exclusions; and rows naming an overload that is not listed.
List<String> coverageProblems(
  List<String> overloads,
  List<CorpusRow> corpus,
  List<ExclusionRow> exclusions,
) {
  final problems = <String>[];
  final listed = overloads.toSet();
  final covered = {for (final row in corpus) row.key};
  final excluded = <String>{};
  for (final row in exclusions) {
    if (!excluded.add(row.key)) problems.add('excluded twice: ${row.key}');
  }
  for (final key in overloads) {
    final inCorpus = covered.contains(key);
    final isExcluded = excluded.contains(key);
    if (!inCorpus && !isExcluded) {
      problems.add('neither corpus nor excluded: $key');
    }
    if (inCorpus && isExcluded) problems.add('both corpus and excluded: $key');
  }
  for (final key in {...covered, ...excluded}) {
    if (!listed.contains(key)) problems.add('not in java-overloads.tsv: $key');
  }
  return problems;
}

void main() {
  final corpus = parseCorpus(readTsv('$_resources/render-corpus.tsv'));
  final exclusions = parseExclusions(readTsv('$_resources/exclusions.tsv'));
  final overloads = [
    for (final cols in readTsv('$_resources/java-overloads.tsv'))
      cols.join('\t'),
  ];
  // The other rows are token and strategy rows (token_parity_test.dart).
  final overloadClasses = {for (final o in overloads) o.split('\t').first};
  final overloadExclusions = [
    for (final row in exclusions)
      if (overloadClasses.contains(row.javaClass)) row,
  ];

  group('render corpus', () {
    for (final row in corpus) {
      test(row.caseId, () {
        final call = corpusCases[row.caseId];
        expect(call, isNotNull, reason: 'no Dart call for ${row.caseId}');
        final gremlinLang = call!(_g()).gremlinLang;
        expect(gremlinLang.getGremlin(), row.dart);
        final parameters = gremlinLang.parameters;
        expect(
          parameters.isEmpty
              ? ''
              : GremlinLang.valueToGremlinLiteral(parameters),
          row.parameters,
        );
      });
    }

    test('case ids are unique and each has a corpus row', () {
      final ids = [for (final row in corpus) row.caseId];
      expect(ids.toSet(), hasLength(ids.length));
      expect(corpusCases.keys.toSet(), ids.toSet());
    });

    test('the __ rows are what tool/gen_anon_corpus.dart writes', () {
      for (final MapEntry(key: path, value: content)
          in generateAnonCorpus().entries) {
        expect(
          File(path).readAsStringSync(),
          content,
          reason: '$path differs; run dart run tool/gen_anon_corpus.dart',
        );
      }
    });
  });

  group('exclusions', () {
    test('every Java overload has exactly one corpus row or exclusion', () {
      expect(overloads, isNotEmpty);
      expect(coverageProblems(overloads, corpus, overloadExclusions), isEmpty);
    });

    test('every exclusion has evidence or an accepted owner', () {
      expect([
        for (final row in exclusions)
          if (exclusionProblem(row) case final problem?) '${row.key}: $problem',
      ], isEmpty);
    });

    test('the checks reject a missing, doubled or wrongly owned row', () {
      final corpusRow = CorpusRow('__', 'out(String...)', 'c', "__.out('a')");
      ExclusionRow excluded(String owner) =>
          ExclusionRow('__', 'in(String...)', 'temporary', owner);
      const listed = ['__\tin(String...)', '__\tout(String...)'];
      expect(coverageProblems(listed, [corpusRow], [excluded('A0f')]), isEmpty);
      expect(coverageProblems(listed, [corpusRow], []), [
        'neither corpus nor excluded: __\tin(String...)',
      ]);
      expect(
        coverageProblems(
          listed,
          [corpusRow],
          [
            excluded('A0f'),
            ExclusionRow('__', 'out(String...)', 'temporary', 'A0f'),
          ],
        ),
        ['both corpus and excluded: __\tout(String...)'],
      );
      expect(exclusionProblem(excluded('TINKERPOP-1234')), isNull);
      expect(exclusionProblem(excluded('A9')), 'unknown owner A9');
      expect(
        exclusionProblem(ExclusionRow('__', 'x()', 'permanent', ' ')),
        'no evidence',
      );
    });
  });

  test(
    'each excluded overload shape in the fixture is an analyzer error',
    () async {
      const fixture = 'test/fixtures/excluded_overloads.dart';
      final lines = File(fixture).readAsLinesSync();
      final rejected = <int>[];
      final accepted = <int>[];
      final until = RegExp(r'// accepted until (\S+)$');
      for (var i = 0; i < lines.length; i++) {
        if (lines[i].endsWith('// rejected')) rejected.add(i + 1);
        final owner = until.firstMatch(lines[i])?.group(1);
        if (owner != null) {
          expect(allowedExclusionOwners, contains(owner), reason: lines[i]);
          accepted.add(i + 1);
        }
      }
      expect(rejected, isNotEmpty);

      final result = await Process.run(Platform.resolvedExecutable, [
        'analyze',
        '--format=machine',
        fixture,
      ]);
      final output = '${result.stdout}${result.stderr}';
      // A line may carry more than one error, as a Scope passed to the
      // one-key aggregate does (wrong type and one argument too many).
      final errorLines = {
        for (final line in output.split('\n'))
          if (line.startsWith('ERROR|')) int.parse(line.split('|')[4]),
      }.toList()..sort();
      expect(errorLines, rejected, reason: output);
    },
    timeout: const Timeout(Duration(minutes: 5)),
  );
}
