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
import 'dart:typed_data';

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';
import 'package:uuid/uuid_value.dart';

import 'cucumber_world.dart';
import 'feature_runner.dart';
import 'gremlin.dart';
import 'graph_setup.dart';
import 'ignores.dart';
import 'value_parser.dart';

/// The tags every official GLV skips, with the reason. Every other scenario
/// runs unless test/feature/ignores.dart names it or one of its tags.
const skipTags = <String, String>{
  'AllowNullPropertyValues':
      'the GLV suites do not test a graph that allows null property values',
  'MultiLabelDefault':
      'the GLV suites do not test a graph that defaults to multi-label output',
  'StepWrite':
      'io() writes a file on the server, which the GLV suites do not check',
  'DataGeometry': 'geometry values cannot be serialized by the GLVs',
};

/// Whether this run passes every "using the parameter" value as a [GValue],
/// as gremlin-go's PARAMETERIZE=true run does.
final parameterize = Platform.environment['PARAMETERIZE'] == 'true';

/// The number of traversals this run submitted whose request has parameters.
int parameterizedRequestCount = 0;

/// Why a scenario is not run, or null when it runs: one of [skipTags], or its
/// entry in the ignore registry.
String? scenarioSkipReason(FeatureScenario scenario) {
  for (final entry in skipTags.entries) {
    if (scenario.tags.contains(entry.key)) {
      return 'tagged @${entry.key}: ${entry.value}';
    }
  }
  final ignore = findIgnore(scenario.name, scenario.tags);
  if (ignore == null) return null;
  return 'ignored by ${ignore.key} in test/feature/ignores.dart '
      '(${ignore.describe})';
}

/// Why a scenario whose generated traversal is a translator placeholder is not
/// run, or null when the generator translated it. [scenarioKey] has the form
/// '<feature path>::<scenario name>' that gremlin.dart uses.
String? placeholderSkipReason(String scenarioKey) {
  final placeholder = generatedPlaceholders[scenarioKey];
  if (placeholder == null) return null;
  final owner = placeholder.owner;
  return owner == null
      ? 'placeholder: ${placeholder.reason}'
      : 'placeholder, owner: $owner: ${placeholder.reason}';
}

class FeatureSteps {
  final CucumberWorld world;
  final GraphSetup graphSetup;

  FeatureSteps(this.world) : graphSetup = GraphSetup(world.serverUrl);

  Future<void> run(FeatureScenario scenario, String scenarioKey) async {
    world.resetScenario(scenario.tags);
    world.scenarioName = scenario.name;
    world.scenarioKey = scenarioKey;
    for (final step in scenario.steps) {
      await runStep(step);
    }
    if (!world.ignore) _assertGeneratedTraversalsConsumed();
  }

  Future<void> runStep(FeatureStep step) async {
    final text = step.text;
    if (world.ignore) return;

    final graphMatch = RegExp(r'^the (\w+) graph$').firstMatch(text);
    if (graphMatch != null) {
      await _chooseGraph(graphMatch.group(1)!);
      return;
    }

    final parameterMatch = RegExp(
      r'^using the parameter (\w+) defined as "(.*)"$',
    ).firstMatch(text);
    if (parameterMatch != null) {
      final name = parameterMatch.group(1)!;
      final value = ValueParser(
        world,
      ).parse(parameterMatch.group(2)!.replaceAll(r'\"', '"'));
      // A P or TextP stays unwrapped, as in gremlin-go.
      world.params[name] = parameterize && value is! P
          ? GValue(name, value)
          : value;
      return;
    }

    final sideEffectMatch = RegExp(
      r'^using the side effect (\w+) defined as "(.*)"$',
    ).firstMatch(text);
    if (sideEffectMatch != null) {
      world.sideEffects[sideEffectMatch.group(1)!] = ValueParser(
        world,
      ).parse(sideEffectMatch.group(2)!.replaceAll(r'\"', '"'));
      return;
    }

    // The intent documents the scenario for readers; all four official GLVs
    // treat it as a no-op.
    if (text == 'the intent' || text == 'the traversal of') {
      return;
    }

    if (text == 'the graph initializer of') {
      await _executeGraphInitializer(step.docString ?? '');
      // Refresh vertex/edge lookups for an emptied graph so v[name].id params
      // resolve correctly.
      if (emptiedGraphs.contains(world.graphName)) {
        await graphSetup.refreshEmptyGraph(
          world.graphDataMap[world.graphName]!,
        );
      }
      return;
    }

    if (text == 'iterated to list') {
      await _iterateToList();
      return;
    }

    if (text == 'iterated next') {
      await _iterateNext();
      return;
    }

    if (text == 'the result should be empty') {
      _assertNoError();
      expect(world.result, isEmpty);
      return;
    }

    final countMatch = RegExp(
      r'^the result should have a count of (\d+)$',
    ).firstMatch(text);
    if (countMatch != null) {
      _assertNoError();
      final expected = int.parse(countMatch.group(1)!);
      var actual = world.result.length;
      // For "iterated next", a single Map result means the count is the number
      // of map entries (e.g. group() returns one Map whose size is the answer).
      if (world.resultIsNext && actual == 1 && world.result.first is Map) {
        actual = (world.result.first as Map).length;
      }
      expect(actual, expected);
      return;
    }

    if (text == 'the result should be ordered') {
      _assertTable(step.table, ordered: true);
      return;
    }

    if (text == 'the result should be unordered') {
      _assertTable(step.table, ordered: false);
      return;
    }

    if (text == 'the result should be of') {
      _assertSubset(step.table);
      return;
    }

    if (text == 'the result should be a tree with a structure of') {
      _assertNoError();
      expect(world.result, hasLength(1));
      final tree = world.result.single;
      expect(tree, isA<Tree>());
      _assertTree(tree as Tree, step.docString ?? '');
      return;
    }

    if (text == 'the result should be a subgraph with the following') {
      _assertNoError();
      expect(world.result, hasLength(1));
      expect(world.result.single, isA<Graph>());
      _assertSubgraph(world.result.single as Graph, step.table);
      return;
    }

    if (text == 'the traversal will raise an error') {
      expect(world.errorMessage, isNotNull);
      return;
    }

    final errorMsgMatch = RegExp(
      r'^the traversal will raise an error with message containing text of "(.*)"$',
    ).firstMatch(text);
    if (errorMsgMatch != null) {
      final expectedText = errorMsgMatch.group(1)!.replaceAll(r'\"', '"');
      if (world.errorMessage == null) {
        fail(
          'Expected traversal to raise an error containing "$expectedText" but it succeeded',
        );
      }
      expect(
        world.errorMessage,
        contains(expectedText),
        reason: 'Error message should contain "$expectedText"',
      );
      return;
    }

    final graphCountMatch = RegExp(
      r'^the graph should return (\d+) for count of "(.*)"$',
    ).firstMatch(text);
    if (graphCountMatch != null) {
      await _assertGraphCount(int.parse(graphCountMatch.group(1)!));
      return;
    }

    if (text == 'nothing should happen because' ||
        text == 'an unsupported test' ||
        text.startsWith('the file ') && text.endsWith(' should exist')) {
      world.ignore = text == 'an unsupported test';
      return;
    }

    throw UnsupportedError('Unsupported feature step: $text');
  }

  Future<void> _chooseGraph(String name) async {
    // @MultiLabel scenarios on the empty graph run on gmultilabel, as
    // gremlin-go and gremlin-python route them.
    final graphName = name == 'empty' && world.tags.contains('MultiLabel')
        ? 'multilabel'
        : name;
    world.graphName = graphName;
    final graph = world.graphDataMap[graphName];
    if (graph == null) throw StateError('Unknown graph: $graphName');
    // @GraphComputerOnly scenarios run with g.withComputer(), as gremlin-dotnet
    // routes them (CommonSteps.cs:168-171).
    final g = traversal()
        .with_(graph.connection)
        .with_('language', 'gremlin-lang');
    world.g = world.tags.contains('GraphComputerOnly') ? g.withComputer() : g;
    if (emptiedGraphs.contains(graphName)) {
      await graphSetup.cleanEmptyGraph(graphTraversalSources[graphName]!);
      graph.vertices = <String, Vertex>{};
      graph.edges = <String, Edge>{};
      graph.vertexProperties = <String, VertexProperty>{};
    }
  }

  Future<void> _iterateToList() async {
    // Build outside the try: a failure to construct the traversal is a harness
    // bug and must not be recorded as the error the scenario expects.
    final traversal = _buildPendingTraversal();
    try {
      world.result = await traversal.toList();
      world.resultIsNext = false;
      world.errorMessage = null;
    } catch (error) {
      world.result = <dynamic>[];
      world.resultIsNext = false;
      world.errorMessage = error.toString();
    }
  }

  Future<void> _iterateNext() async {
    final traversal = _buildPendingTraversal();
    try {
      final value = await traversal.hasNext() ? await traversal.next() : null;
      if (value == null) {
        world.result = <dynamic>[];
      } else if (value is Iterable && value is! String && value is! Map) {
        world.result = List<dynamic>.from(value);
      } else {
        world.result = <dynamic>[value];
      }
      world.resultIsNext = true;
      world.errorMessage = null;
    } catch (error) {
      world.result = <dynamic>[];
      world.resultIsNext = false;
      world.errorMessage = error.toString();
    }
  }

  GraphTraversalSource _sourceWithSideEffects() {
    var source = world.g!;
    for (final entry in world.sideEffects.entries) {
      source = source.withSideEffect(entry.key, entry.value);
    }
    return source;
  }

  GraphTraversal? _takeGeneratedTraversal() {
    final traversals = generatedTraversals[world.scenarioKey];
    if (traversals == null ||
        world.generatedTraversalIndex >= traversals.length) {
      return null;
    }
    final parameters =
        generatedTraversalParameters[world.scenarioKey] ?? const <String>{};
    final traversal = Function.apply(
      traversals[world.generatedTraversalIndex],
      [_sourceWithSideEffects()],
      {
        for (final entry in world.params.entries)
          if (parameters.contains(entry.key)) Symbol(entry.key): entry.value,
      },
    );
    if (traversal is! GraphTraversal) {
      throw StateError(
        'Generated traversal returned ${traversal.runtimeType} instead of GraphTraversal',
      );
    }
    world.generatedTraversalIndex++;
    if (traversal.gremlinLang.parameters.isNotEmpty) {
      parameterizedRequestCount++;
    }
    return traversal;
  }

  Future<void> _executeGraphInitializer(String _) async {
    final traversal = _takeRequiredGeneratedTraversal('graph initializer');
    await traversal.toList();
  }

  GraphTraversal _buildPendingTraversal() {
    return _takeRequiredGeneratedTraversal('traversal under test');
  }

  GraphTraversal _takeRequiredGeneratedTraversal(String context) {
    final traversal = _takeGeneratedTraversal();
    if (traversal != null) return traversal;
    throw StateError(
      'No generated traversal for scenario ${world.scenarioName} '
      '(script ${world.generatedTraversalIndex}) while executing $context; '
      're-run build/generate.groovy',
    );
  }

  void _assertGeneratedTraversalsConsumed() {
    final traversals = generatedTraversals[world.scenarioKey];
    if (traversals == null) {
      throw StateError(
        'No generated traversals for scenario ${world.scenarioName}; '
        're-run build/generate.groovy',
      );
    }
    if (world.generatedTraversalIndex != traversals.length) {
      throw StateError(
        'Scenario ${world.scenarioName} consumed '
        '${world.generatedTraversalIndex} of ${traversals.length} '
        'generated traversals',
      );
    }
  }

  void _assertNoError() {
    if (world.errorMessage != null) {
      fail(world.errorMessage!);
    }
  }

  void _assertTable(List<Map<String, String>> table, {required bool ordered}) {
    _assertNoError();
    expect(
      world.result.length,
      table.length,
      reason: 'result: ${world.result}',
    );
    final expected = table
        .map((row) => ValueParser(world).parse(row['result']!))
        .toList();
    if (ordered) {
      for (var i = 0; i < expected.length; i++) {
        expect(
          _deepEquals(world.result[i], expected[i]),
          isTrue,
          reason: 'expected ${expected[i]} but got ${world.result[i]}',
        );
      }
      return;
    }

    final remaining = List<dynamic>.from(world.result);
    for (final expectedValue in expected) {
      final index = remaining.indexWhere(
        (actual) => _deepEquals(actual, expectedValue),
      );
      expect(
        index,
        isNonNegative,
        reason: 'expected $expectedValue in ${world.result}',
      );
      remaining.removeAt(index);
    }
    expect(remaining, isEmpty);
  }

  void _assertSubset(List<Map<String, String>> table) {
    _assertNoError();
    final expected = table
        .map((row) => ValueParser(world).parse(row['result']!))
        .toList();
    for (final actual in world.result) {
      expect(
        expected.any((value) => _deepEquals(actual, value)),
        isTrue,
        reason: 'unexpected result $actual',
      );
    }
  }

  void _assertTree(Tree tree, String expected) {
    final lines = expected
        .split('\n')
        .where((line) => line.trim().isNotEmpty)
        .toList();
    final expectedTree = _ExpectedTree();
    final stack = <_ExpectedTree>[expectedTree];

    for (var i = 0; i < lines.length; i++) {
      final line = lines[i];
      final marker = line.indexOf('|--');
      if (marker < 0) {
        throw FormatException('Invalid tree expectation line: $line');
      }
      // The feature reader trims only the first line of a doc string. The
      // remaining lines retain its six-space Gherkin indentation.
      final depth = marker <= 6 ? 0 : (marker - 6) ~/ 3;
      final label = line.substring(marker + 3).trim();
      while (stack.length > depth + 1) {
        stack.removeLast();
      }
      final child = _ExpectedTree();
      stack.last.children[label] = child;
      stack.add(child);
    }

    void compare(Tree actual, _ExpectedTree expectedNode) {
      final actualChildren = <String, Tree>{
        for (final entry in actual.entries) _treeLabel(entry.key): entry.value,
      };
      expect(actualChildren.keys.toSet(), expectedNode.children.keys.toSet());
      for (final entry in expectedNode.children.entries) {
        compare(actualChildren[entry.key]!, entry.value);
      }
    }

    compare(tree, expectedTree);
  }

  void _assertSubgraph(Graph graph, List<Map<String, String>> table) {
    final edgeRows = table
        .map((row) => row['edges'])
        .whereType<String>()
        .map(ValueParser(world).parse)
        .cast<Edge>()
        .toList();
    final vertexRows = table
        .map((row) => row['vertices'])
        .whereType<String>()
        .map(ValueParser(world).parse)
        .cast<Vertex>()
        .toList();

    if (edgeRows.isNotEmpty ||
        table.firstOrNull?.containsKey('edges') == true) {
      _assertElementsUnordered(graph.edges, edgeRows);
    }
    if (vertexRows.isNotEmpty ||
        table.firstOrNull?.containsKey('vertices') == true) {
      _assertElementsUnordered(graph.vertices, vertexRows);
    }
  }

  void _assertElementsUnordered(List<Element> actual, List<Element> expected) {
    expect(actual, hasLength(expected.length), reason: 'actual: $actual');
    final remaining = List<Element>.from(actual);
    for (final element in expected) {
      final index = remaining.indexWhere((actual) => actual == element);
      expect(index, isNonNegative, reason: 'expected $element in $remaining');
      remaining.removeAt(index);
    }
  }

  String _treeLabel(dynamic value) {
    final graph = world.graphDataMap[world.graphName];
    if (value is Vertex && graph != null) {
      final name = graph.vertices.entries
          .where((entry) => entry.value.id == value.id)
          .map((entry) => entry.key)
          .firstOrNull;
      return name == null ? value.toString() : 'v[$name]';
    }
    if (value is Edge && graph != null) {
      final name = graph.edges.entries
          .where((entry) => entry.value.id == value.id)
          .map((entry) => entry.key)
          .firstOrNull;
      return name == null ? value.toString() : 'e[$name]';
    }
    if (value is int) return 'd[$value].i';
    return value.toString();
  }

  Future<void> _assertGraphCount(int count) async {
    _assertNoError();
    final traversal = _takeRequiredGeneratedTraversal('graph-count assertion');
    final result = await traversal.toList();
    expect(result.length, count);
  }

  bool _deepEquals(dynamic actual, dynamic expected) {
    final a = _normalize(actual);
    final b = _normalize(expected);
    if (a is double && b is double && a.isNaN && b.isNaN) return true;
    if (a is List && b is List) {
      if (a.length != b.length) return false;
      for (var i = 0; i < a.length; i++) {
        if (!_deepEquals(a[i], b[i])) return false;
      }
      return true;
    }
    if (a is Set && b is Set) {
      if (a.length != b.length) return false;
      final remaining = b.toList();
      for (final value in a) {
        final index = remaining.indexWhere((item) => _deepEquals(value, item));
        if (index < 0) return false;
        remaining.removeAt(index);
      }
      return true;
    }
    if (a is Map && b is Map) {
      if (a.length != b.length) return false;
      for (final aEntry in a.entries) {
        // Use deep key equality (Dart's Map.containsKey uses == which fails for List keys)
        final bEntry = b.entries
            .where((e) => _deepEquals(e.key, aEntry.key))
            .firstOrNull;
        if (bEntry == null || !_deepEquals(aEntry.value, bEntry.value)) {
          return false;
        }
      }
      return true;
    }
    if (a is Uint8List && b is Uint8List) {
      if (a.length != b.length) return false;
      for (var i = 0; i < a.length; i++) {
        if (a[i] != b[i]) return false;
      }
      return true;
    }
    return a == b;
  }

  dynamic _normalize(dynamic value) {
    if (value is GInt) return value.value;
    if (value is GLong) return value.value;
    if (value is GFloat) return value.value;
    if (value is GDouble) return value.value;
    if (value is GByte) return value.value;
    if (value is GShort) return value.value;
    if (value is GDecimal) return value.toDouble();
    if (value is UuidValue) return value.toString();
    if (value is GremlinEnum) return value.toString();
    if (value is Path) return value.objects.map(_normalize).toList();
    if (value is Property) return Property(value.key, _normalize(value.value));
    if (value is VertexProperty) {
      return VertexProperty(value.id, value.key, _normalize(value.value));
    }
    if (value is List) return value.map(_normalize).toList();
    if (value is Set) return value.map(_normalize).toSet();
    if (value is Map) {
      return value.map(
        (key, val) => MapEntry(_normalize(key), _normalize(val)),
      );
    }
    return value;
  }
}

class _ExpectedTree {
  final Map<String, _ExpectedTree> children = <String, _ExpectedTree>{};
}
