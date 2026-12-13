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

// The rendering of withStrategies() for every strategy class the package
// exports, by class name, with every configuration key set. RemoteStrategy is
// left out: it attaches a connection on the client and is never sent.
final _cases = <String, (TraversalStrategy, String)>{
  'PartitionStrategy': (
    PartitionStrategy(
      partitionKey: '_partition',
      writePartition: 'a',
      readPartitions: ['a', 'b'],
      includeMetaProperties: true,
    ),
    "new PartitionStrategy(partitionKey:'_partition',writePartition:'a',"
        "readPartitions:['a','b'],includeMetaProperties:true)",
  ),
  'SubgraphStrategy': (
    SubgraphStrategy(
      vertices: Anon.hasLabel('person'),
      edges: Anon.has('weight', P.gt(0.5)),
      vertexProperties: Anon.hasNot('secret'),
      checkAdjacentVertices: false,
    ),
    "new SubgraphStrategy(vertices:__.hasLabel('person'),"
        "edges:__.has('weight',gt(0.5D)),vertexProperties:__.hasNot('secret'),"
        'checkAdjacentVertices:false)',
  ),
  'SeedStrategy': (SeedStrategy(seed: 999999), 'new SeedStrategy(seed:999999)'),
  'ReadOnlyStrategy': (ReadOnlyStrategy(), 'ReadOnlyStrategy'),
  'VertexProgramStrategy': (
    VertexProgramStrategy(
      graphComputer: 'org.example.Computer',
      workers: 4,
      persist: 'vertexProperties',
      result: 'graph',
      vertices: Anon.hasLabel('person'),
      edges: Anon.bothE('knows'),
      configuration: {'extra': 1},
    ),
    "new VertexProgramStrategy(graphComputer:'org.example.Computer',"
        "workers:4,persist:'vertexProperties',result:'graph',"
        "vertices:__.hasLabel('person'),edges:__.bothE('knows'),extra:1)",
  ),
  'AdjacentToIncidentStrategy': (
    AdjacentToIncidentStrategy(),
    'AdjacentToIncidentStrategy',
  ),
  'ByModulatorOptimizationStrategy': (
    ByModulatorOptimizationStrategy(),
    'ByModulatorOptimizationStrategy',
  ),
  'ComputerFinalizationStrategy': (
    ComputerFinalizationStrategy(),
    'ComputerFinalizationStrategy',
  ),
  'ComputerVerificationStrategy': (
    ComputerVerificationStrategy(),
    'ComputerVerificationStrategy',
  ),
  'ConnectiveStrategy': (ConnectiveStrategy(), 'ConnectiveStrategy'),
  'CountStrategy': (CountStrategy(), 'CountStrategy'),
  'EarlyLimitStrategy': (EarlyLimitStrategy(), 'EarlyLimitStrategy'),
  'ElementIdStrategy': (ElementIdStrategy(), 'ElementIdStrategy'),
  'FilterRankingStrategy': (FilterRankingStrategy(), 'FilterRankingStrategy'),
  'GraphFilterStrategy': (GraphFilterStrategy(), 'GraphFilterStrategy'),
  'IdentityRemovalStrategy': (
    IdentityRemovalStrategy(),
    'IdentityRemovalStrategy',
  ),
  'IncidentToAdjacentStrategy': (
    IncidentToAdjacentStrategy(),
    'IncidentToAdjacentStrategy',
  ),
  'InlineFilterStrategy': (InlineFilterStrategy(), 'InlineFilterStrategy'),
  'LambdaRestrictionStrategy': (
    LambdaRestrictionStrategy(),
    'LambdaRestrictionStrategy',
  ),
  'LazyBarrierStrategy': (LazyBarrierStrategy(), 'LazyBarrierStrategy'),
  'MatchPredicateStrategy': (
    MatchPredicateStrategy(),
    'MatchPredicateStrategy',
  ),
  'MessagePassingReductionStrategy': (
    MessagePassingReductionStrategy(),
    'MessagePassingReductionStrategy',
  ),
  'OrderLimitStrategy': (OrderLimitStrategy(), 'OrderLimitStrategy'),
  'PathProcessorStrategy': (PathProcessorStrategy(), 'PathProcessorStrategy'),
  'PathRetractionStrategy': (
    PathRetractionStrategy(),
    'PathRetractionStrategy',
  ),
  'ProductiveByStrategy': (
    // ignore: deprecated_member_use_from_same_package
    ProductiveByStrategy(),
    'ProductiveByStrategy',
  ),
  'ProfileStrategy': (ProfileStrategy(), 'ProfileStrategy'),
  'ReferenceElementStrategy': (
    ReferenceElementStrategy(),
    'ReferenceElementStrategy',
  ),
  'RepeatUnrollStrategy': (RepeatUnrollStrategy(), 'RepeatUnrollStrategy'),
  'StandardVerificationStrategy': (
    StandardVerificationStrategy(),
    'StandardVerificationStrategy',
  ),
  'VertexProgramRestrictionStrategy': (
    VertexProgramRestrictionStrategy(),
    'VertexProgramRestrictionStrategy',
  ),
  'ReservedKeysVerificationStrategy': (
    ReservedKeysVerificationStrategy(
      throwException: true,
      logWarning: false,
      keys: {'id', 'label'},
    ),
    'new ReservedKeysVerificationStrategy(throwException:true,'
        "logWarning:false,keys:{'id','label'})",
  ),
  'EdgeLabelVerificationStrategy': (
    EdgeLabelVerificationStrategy(throwException: true, logWarning: false),
    'new EdgeLabelVerificationStrategy(throwException:true,logWarning:false)',
  ),
  'MatchAlgorithmStrategy': (
    MatchAlgorithmStrategy(matchAlgorithm: 'greedy'),
    "new MatchAlgorithmStrategy(matchAlgorithm:'greedy')",
  ),
  'HaltedTraverserStrategy': (
    HaltedTraverserStrategy(haltedTraverserFactory: 'org.example.Factory'),
    "new HaltedTraverserStrategy(haltedTraverserFactory:'org.example.Factory')",
  ),
};

GraphTraversalSource _g() =>
    GraphTraversalSource(Graph(), TraversalStrategies());

void main() {
  group('every strategy class renders its configuration', () {
    test('every exported strategy class has a case', () {
      final exported =
          File('test/unit/api_names.txt')
              .readAsLinesSync()
              .map((l) => l.trim())
              .where((l) => l.endsWith('Strategy'))
              .toSet()
            ..removeAll(['TraversalStrategy', 'RemoteStrategy']);
      expect({..._cases.keys, 'OptionsStrategy'}, exported);
    });

    for (final MapEntry(key: name, value: (strategy, rendered))
        in _cases.entries) {
      test(name, () {
        expect(strategy.strategyName, name);
        expect(
          _g().withStrategies(strategy).V().gremlinLang.getGremlin(),
          'g.withStrategies($rendered).V()',
        );
      });
    }

    test('a strategy without its optional keys renders its name only', () {
      expect(
        _g()
            .withStrategies(
              PartitionStrategy(),
              SubgraphStrategy(),
              MatchAlgorithmStrategy(),
            )
            .V()
            .gremlinLang
            .getGremlin(),
        'g.withStrategies(PartitionStrategy,SubgraphStrategy,'
        'MatchAlgorithmStrategy).V()',
      );
    });

    test('SeedStrategy sends a GLong seed as a plain number', () {
      expect(
        _g()
            .withStrategies(SeedStrategy(seed: GLong(7)))
            .V()
            .gremlinLang
            .getGremlin(),
        'g.withStrategies(new SeedStrategy(seed:7)).V()',
      );
    });

    test('OptionsStrategy renders multilabel and singlelabel in the text and '
        'keeps every other key out of it', () {
      final gl = _g()
          .withStrategies(
            OptionsStrategy({
              'multilabel': true,
              'singlelabel': true,
              'timeoutMillis': 500,
              'other': 'x',
            }),
          )
          .V()
          .gremlinLang;
      expect(gl.getGremlin(), 'g.with("multilabel").with("singlelabel").V()');
      expect(gl.getOptionsStrategies().single.configuration, {
        'multilabel': true,
        'singlelabel': true,
        'timeoutMillis': 500,
        'other': 'x',
      });
    });

    test('withoutStrategies renders each class by name', () {
      expect(
        _g()
            .withoutStrategies(ReadOnlyStrategy, CountStrategy)
            .V()
            .gremlinLang
            .getGremlin(),
        'g.withoutStrategies(ReadOnlyStrategy,CountStrategy).V()',
      );
    });
  });
}
