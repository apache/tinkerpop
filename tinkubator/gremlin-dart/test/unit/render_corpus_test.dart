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
final Map<String, Traversal Function(GraphTraversalSource g)> corpusCases = {
  'source-V-none': (g) => g.V(),
  'source-E-objects': (g) => g.E(1, 1),
  'source-E-traversal': (g) => g.E(Anon.out()),
  'source-V-traversal': (g) => g.V(Anon.out()),
  'source-addE-string': (g) => g.addE('a'),
  'source-addE-traversal': (g) => g.addE(Anon.out()),
  'source-addV-none': (g) => g.addV(),
  'source-call-none': (g) => g.call(),
  'source-call-string': (g) => g.call('a'),
  'source-call-string-map': (g) => g.call('a', {'a': 1}),
  'source-call-string-map-traversal': (g) => g.call('a', {'a': 1}, Anon.out()),
  'source-call-string-traversal': (g) => g.call('a', Anon.out()),
  'source-inject-objects': (g) => g.inject(1, 1),
  'source-io-string': (g) => g.io('a'),
  'source-mergeE-map': (g) => g.mergeE({'a': 1}),
  'source-mergeE-traversal': (g) => g.mergeE(Anon.out()),
  'source-mergeV-map': (g) => g.mergeV({'a': 1}),
  'source-mergeV-traversal': (g) => g.mergeV(Anon.out()),
  'source-union-traversals': (g) => g.union(Anon.out(), Anon.in_()),
  'source-with-string': (g) => g.with_('a').V(),
  'source-with-string-object': (g) => g.with_('a', 1).V(),
  'source-withBulk-boolean': (g) => g.withBulk(true).V(),
  'source-withPath-none': (g) => g.withPath().V(),
  'source-withSack-object': (g) => g.withSack(1).V(),
  'source-withSack-object-operator': (g) => g.withSack(1, operator_.sum).V(),
  'source-withSideEffect-string-object': (g) => g.withSideEffect('a', 1).V(),
  'source-withSideEffect-string-object-operator': (g) =>
      g.withSideEffect('a', 1, operator_.sum).V(),
  'source-withStrategies-strategies': (g) =>
      g.withStrategies(ReadOnlyStrategy(), ReadOnlyStrategy()).V(),
  'source-withoutStrategies-classes': (g) =>
      g.withoutStrategies(ReadOnlyStrategy, ReadOnlyStrategy).V(),
  'traversal-E-objects': (g) => g.V().E(1, 1),
  'traversal-E-traversal': (g) => g.V().E(Anon.out()),
  'traversal-V-objects': (g) => g.V().V(1, 1),
  'traversal-V-traversal': (g) => g.V().V(Anon.out()),
  'traversal-addE-string': (g) => g.V().addE('a'),
  'traversal-addE-traversal': (g) => g.V().addE(Anon.out()),
  'traversal-addV-none': (g) => g.V().addV(),
  'traversal-aggregate-string': (g) => g.V().aggregate('a'),
  'traversal-all-predicate': (g) => g.V().all(P.gt(1)),
  'traversal-and-traversals': (g) => g.V().and_(Anon.out(), Anon.in_()),
  'traversal-any-predicate': (g) => g.V().any(P.gt(1)),
  'traversal-as-strings': (g) => g.V().as_('a', 'b', 'c'),
  'traversal-asBool-none': (g) => g.V().asBool(),
  'traversal-asDate-none': (g) => g.V().asDate(),
  'traversal-asNumber-none': (g) => g.V().asNumber(),
  'traversal-asNumber-gtype': (g) => g.V().asNumber(gtype.INT),
  'traversal-asString-none': (g) => g.V().asString(),
  'traversal-asString-scope': (g) => g.V().asString(scope.local),
  'traversal-barrier-none': (g) => g.V().barrier(),
  'traversal-barrier-consumer': (g) => g.V().barrier(barrier.normSack),
  'traversal-barrier-int': (g) => g.V().barrier(1),
  'traversal-both-none': (g) => g.V().both(),
  'traversal-both-strings': (g) => g.V().both('a', 'b'),
  'traversal-bothE-none': (g) => g.V().bothE(),
  'traversal-bothE-strings': (g) => g.V().bothE('a', 'b'),
  'traversal-bothV-none': (g) => g.V().bothV(),
  'traversal-branch-traversal': (g) => g.V().branch(Anon.out()),
  'traversal-by-none': (g) => g.V().order().by(),
  'traversal-by-comparator': (g) => g.V().order().by(order.desc),
  'traversal-by-function-comparator': (g) => g.V().order().by(t.id, order.desc),
  'traversal-by-function': (g) => g.V().order().by(t.id),
  'traversal-by-order': (g) => g.V().order().by(order.desc),
  'traversal-by-string': (g) => g.V().order().by('a'),
  'traversal-by-string-comparator': (g) => g.V().order().by('a', order.desc),
  'traversal-by-t': (g) => g.V().order().by(t.id),
  'traversal-by-traversal': (g) => g.V().order().by(Anon.out()),
  'traversal-by-traversal-comparator': (g) =>
      g.V().order().by(Anon.out(), order.desc),
  'traversal-call-string': (g) => g.V().call('a'),
  'traversal-call-string-map': (g) => g.V().call('a', {'a': 1}),
  'traversal-call-string-map-traversal': (g) =>
      g.V().call('a', {'a': 1}, Anon.out()),
  'traversal-call-string-traversal': (g) => g.V().call('a', Anon.out()),
  'traversal-cap-strings': (g) => g.V().cap('a', 'b', 'c'),
  'traversal-choose-function': (g) => g.V().choose(t.id),
  'traversal-choose-p-traversal': (g) => g.V().choose(P.gt(1), Anon.out()),
  'traversal-choose-p-traversal-traversal': (g) =>
      g.V().choose(P.gt(1), Anon.out(), Anon.out()),
  'traversal-choose-predicate-traversal': (g) =>
      g.V().choose(P.gt(1), Anon.out()),
  'traversal-choose-predicate-traversal-traversal': (g) =>
      g.V().choose(P.gt(1), Anon.out(), Anon.out()),
  'traversal-choose-t': (g) => g.V().choose(t.id),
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
  'traversal-count-scope': (g) => g.V().count(scope.local),
  'traversal-cyclicPath-none': (g) => g.V().cyclicPath(),
  'traversal-dateAdd-dt-int': (g) => g.V().dateAdd(dt.day, 1),
  'traversal-dateDiff-date': (g) => g.V().dateDiff(DateTime.utc(1970)),
  'traversal-dateDiff-offsetdatetime': (g) =>
      g.V().dateDiff(DateTime.utc(2020)),
  'traversal-dateDiff-traversal': (g) => g.V().dateDiff(Anon.out()),
  'traversal-dedup-scope-strings': (g) => g.V().dedup(scope.local, 'a', 'b'),
  'traversal-dedup-strings': (g) => g.V().dedup('a', 'b'),
  'traversal-difference-object': (g) => g.V().difference(1),
  'traversal-discard-none': (g) => g.V().discard(),
  'traversal-disjunct-object': (g) => g.V().disjunct(1),
  'traversal-drop-none': (g) => g.V().drop(),
  'traversal-element-none': (g) => g.V().element(),
  'traversal-elementMap-strings': (g) => g.V().elementMap('a', 'b'),
  'traversal-emit-none': (g) => g.V().emit(),
  'traversal-emit-predicate': (g) => g.V().emit(P.gt(1)),
  'traversal-emit-traversal': (g) => g.V().emit(Anon.out()),
  'traversal-fail-none': (g) => g.V().fail(),
  'traversal-fail-string': (g) => g.V().fail('a'),
  'traversal-filter-predicate': (g) => g.V().filter(P.gt(1)),
  'traversal-filter-traversal': (g) => g.V().filter(Anon.out()),
  'traversal-flatMap-traversal': (g) => g.V().flatMap(Anon.out()),
  'traversal-fold-none': (g) => g.V().fold(),
  'traversal-fold-object-bifunction': (g) => g.V().fold(1, operator_.sum),
  'traversal-format-string': (g) => g.V().format_('a'),
  'traversal-from-string': (g) => g.addE('x').from_('a'),
  'traversal-from-traversal': (g) => g.addE('x').from_(Anon.out()),
  'traversal-group-none': (g) => g.V().group(),
  'traversal-group-string': (g) => g.V().group('a'),
  'traversal-groupCount-none': (g) => g.V().groupCount(),
  'traversal-groupCount-string': (g) => g.V().groupCount('a'),
  'traversal-has-string': (g) => g.V().has('a'),
  'traversal-has-string-object': (g) => g.V().has('a', 1),
  'traversal-has-string-predicate': (g) => g.V().has('a', P.gt(1)),
  'traversal-has-string-string-object': (g) => g.V().has('a', 'b', 1),
  'traversal-has-string-string-predicate': (g) => g.V().has('a', 'b', P.gt(1)),
  'traversal-has-string-string-traversal': (g) =>
      g.V().has('a', 'b', Anon.out()),
  'traversal-has-string-traversal': (g) => g.V().has('a', Anon.out()),
  'traversal-has-token-object': (g) => g.V().has(t.id, 1),
  'traversal-has-token-predicate': (g) => g.V().has(t.id, P.gt(1)),
  'traversal-has-token-traversal': (g) => g.V().has(t.id, Anon.out()),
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
  'traversal-key-none': (g) => g.V().key_(),
  'traversal-lTrim-none': (g) => g.V().lTrim(),
  'traversal-lTrim-scope': (g) => g.V().lTrim(scope.local),
  'traversal-label-none': (g) => g.V().label(),
  'traversal-length-none': (g) => g.V().length(),
  'traversal-length-scope': (g) => g.V().length(scope.local),
  'traversal-limit-scope-long': (g) => g.V().limit(scope.local, 1),
  'traversal-limit-long': (g) => g.V().limit(1),
  'traversal-local-traversal': (g) => g.V().local(Anon.out()),
  'traversal-loops-none': (g) => g.V().loops(),
  'traversal-loops-string': (g) => g.V().loops('a'),
  'traversal-map-traversal': (g) => g.V().map_(Anon.out()),
  'traversal-match-string': (g) => g.V().match_('a'),
  'traversal-match-string-map': (g) => g.V().match_('a', {'a': 1}),
  'traversal-match-traversals': (g) =>
      g.V().match_(Anon.as_('a').out().as_('b'), Anon.as_('b').in_().as_('c')),
  'traversal-math-string': (g) => g.V().math_('a'),
  'traversal-max-none': (g) => g.V().max(),
  'traversal-max-scope': (g) => g.V().max(scope.local),
  'traversal-mean-none': (g) => g.V().mean(),
  'traversal-mean-scope': (g) => g.V().mean(scope.local),
  'traversal-merge-object': (g) => g.V().merge_(1),
  'traversal-mergeE-none': (g) => g.V().mergeE(),
  'traversal-mergeE-map': (g) => g.V().mergeE({'a': 1}),
  'traversal-mergeE-traversal': (g) => g.V().mergeE(Anon.out()),
  'traversal-mergeV-none': (g) => g.V().mergeV(),
  'traversal-mergeV-map': (g) => g.V().mergeV({'a': 1}),
  'traversal-mergeV-traversal': (g) => g.V().mergeV(Anon.out()),
  'traversal-min-none': (g) => g.V().min(),
  'traversal-min-scope': (g) => g.V().min(scope.local),
  'traversal-none-predicate': (g) => g.V().none(P.gt(1)),
  'traversal-not-traversal': (g) => g.V().not_(Anon.out()),
  'traversal-option-m-map': (g) =>
      g.V().choose(Anon.out()).option(merge.onCreate, {'a': 1}),
  'traversal-option-m-traversal': (g) =>
      g.V().choose(Anon.out()).option(1, Anon.out()),
  'traversal-option-merge-map-cardinality': (g) =>
      g.mergeV(null).option(merge.onCreate, {'a': 1}, cardinality.list),
  'traversal-option-traversal': (g) =>
      g.V().branch(Anon.out()).option(Anon.out()),
  'traversal-optional-traversal': (g) => g.V().optional(Anon.out()),
  'traversal-or-traversals': (g) => g.V().or_(Anon.out(), Anon.in_()),
  'traversal-order-none': (g) => g.V().order(),
  'traversal-order-scope': (g) => g.V().order(scope.local),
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
      g.V().property(cardinality.list, 1, 1, 1, 1),
  'traversal-propertyMap-strings': (g) => g.V().propertyMap('a', 'b'),
  'traversal-rTrim-none': (g) => g.V().rTrim(),
  'traversal-rTrim-scope': (g) => g.V().rTrim(scope.local),
  'traversal-range-scope-long-long': (g) => g.V().range(scope.local, 1, 1),
  'traversal-range-long-long': (g) => g.V().range(1, 1),
  'traversal-read-none': (g) => g.io('a.json').read(),
  'traversal-repeat-string-traversal': (g) => g.V().repeat('a', Anon.out()),
  'traversal-repeat-traversal': (g) => g.V().repeat(Anon.out()),
  'traversal-replace-scope-string-string': (g) =>
      g.V().replace(scope.local, 'a', 'b'),
  'traversal-replace-string-string': (g) => g.V().replace('a', 'b'),
  'traversal-reverse-none': (g) => g.V().reverse(),
  'traversal-sack-none': (g) => g.V().sack(),
  'traversal-sack-bifunction': (g) => g.V().sack(operator_.sum),
  'traversal-sample-scope-int': (g) => g.V().sample(scope.local, 1),
  'traversal-sample-int': (g) => g.V().sample(1),
  'traversal-select-column': (g) => g.V().select(column.keys),
  'traversal-select-pop-string': (g) => g.V().select(pop.last, 'a'),
  'traversal-select-pop-traversal': (g) => g.V().select(pop.last, Anon.out()),
  'traversal-select-string': (g) => g.V().select('a'),
  'traversal-select-strings': (g) => g.V().select('a', 'b', 'c', 'd'),
  'traversal-select-traversal': (g) => g.V().select(Anon.out()),
  'traversal-shortestPath-none': (g) => g.V().identity().shortestPath(),
  'traversal-sideEffect-traversal': (g) => g.V().sideEffect(Anon.out()),
  'traversal-simplePath-none': (g) => g.V().simplePath(),
  'traversal-skip-scope-long': (g) => g.V().skip(scope.local, 1),
  'traversal-skip-long': (g) => g.V().skip(1),
  'traversal-split-scope-string': (g) => g.V().split(scope.local, 'a'),
  'traversal-split-string': (g) => g.V().split('a'),
  'traversal-subgraph-string': (g) => g.V().subgraph('a'),
  'traversal-substring-scope-int': (g) => g.V().substring(scope.local, 1),
  'traversal-substring-scope-int-int': (g) =>
      g.V().substring(scope.local, 1, 1),
  'traversal-substring-int': (g) => g.V().substring(1),
  'traversal-substring-int-int': (g) => g.V().substring(1, 1),
  'traversal-sum-none': (g) => g.V().sum(),
  'traversal-sum-scope': (g) => g.V().sum(scope.local),
  'traversal-tail-none': (g) => g.V().tail(),
  'traversal-tail-scope': (g) => g.V().tail(scope.local),
  'traversal-tail-scope-long': (g) => g.V().tail(scope.local, 1),
  'traversal-tail-long': (g) => g.V().tail(1),
  'traversal-timeLimit-long': (g) => g.V().timeLimit(1),
  'traversal-times-int': (g) => g.V().times(1),
  'traversal-to-direction': (g) => g.V().to(direction.OUT),
  'traversal-to-direction-strings': (g) => g.V().to(direction.OUT, 'a', 'b'),
  'traversal-to-string': (g) => g.addE('x').to('a'),
  'traversal-to-traversal': (g) => g.addE('x').to(Anon.out()),
  'traversal-toE-direction': (g) => g.V().toE(direction.OUT),
  'traversal-toE-direction-strings': (g) => g.V().toE(direction.OUT, 'a', 'b'),
  'traversal-toLower-none': (g) => g.V().toLower(),
  'traversal-toLower-scope': (g) => g.V().toLower(scope.local),
  'traversal-toUpper-none': (g) => g.V().toUpper(),
  'traversal-toUpper-scope': (g) => g.V().toUpper(scope.local),
  'traversal-toV-direction': (g) => g.V().toV(direction.OUT),
  'traversal-tree-none': (g) => g.V().tree(),
  'traversal-tree-string': (g) => g.V().tree('a'),
  'traversal-trim-none': (g) => g.V().trim(),
  'traversal-trim-scope': (g) => g.V().trim(scope.local),
  'traversal-unfold-none': (g) => g.V().unfold(),
  'traversal-union-traversals': (g) => g.V().union(Anon.out(), Anon.in_()),
  'traversal-until-predicate': (g) => g.V().until(P.gt(1)),
  'traversal-until-traversal': (g) => g.V().until(Anon.out()),
  'traversal-value-none': (g) => g.V().value_(),
  'traversal-valueMap-strings': (g) => g.V().valueMap('a', 'b'),
  'traversal-valueMap-boolean-strings': (g) => g.V().valueMap(true, 'a', 'b'),
  'traversal-values-strings': (g) => g.V().values('a', 'b'),
  'traversal-where-predicate': (g) => g.V().where(P.eq('a')),
  'traversal-where-string-predicate': (g) => g.V().where('a', P.eq('a')),
  'traversal-where-traversal': (g) => g.V().where(Anon.out()),
  'traversal-with-string': (g) => g.V().with_('a'),
  'traversal-with-string-object': (g) => g.V().with_('a', 1),
  'traversal-write-none': (g) => g.io('a.json').write(),
  'traversal-out-string': (g) => g.V().out('a'),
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

  CorpusRow(this.javaClass, this.overload, this.caseId, this.dart);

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
      CorpusRow(cols[0], cols[1], cols[2], cols[3])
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
    if (!inCorpus && !isExcluded)
      problems.add('neither corpus nor excluded: $key');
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
        expect(call!(_g()).gremlinLang.getGremlin(), row.dart);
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
      final errorLines = [
        for (final line in output.split('\n'))
          if (line.startsWith('ERROR|')) int.parse(line.split('|')[4]),
      ]..sort();
      expect(errorLines, rejected, reason: output);
    },
    timeout: const Timeout(Duration(minutes: 5)),
  );
}
