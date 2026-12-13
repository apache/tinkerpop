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
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Checks the GraphBinary reader and writer against gremlin-test's shared
// *-v4.gbin fixtures and the values in model.dart.

import 'dart:io';
import 'dart:typed_data';

import 'package:gremlin_dart/src/structure/graph.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_reader.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_writer.dart';
import 'package:gremlin_dart/src/structure/pdt.dart';
import 'package:test/test.dart';

import 'model.dart';

// gremlin-test's GraphBinary fixture files: IO_TEST_DIRECTORY when set, as in
// the official GLVs' model tests, then GREMLIN_TEST_GRAPHBINARY (docker compose
// mounts them there), else the path within the source tree.
Directory _fixtureDir() {
  final dir = Directory(
    Platform.environment['IO_TEST_DIRECTORY'] ??
        Platform.environment['GREMLIN_TEST_GRAPHBINARY'] ??
        '../../gremlin-test/src/main/resources/org/apache/tinkerpop/gremlin/'
            'structure/io/graphbinary',
  );
  if (!dir.existsSync()) {
    fail(
      'gremlin-test GraphBinary fixtures not found at ${dir.path}; run from '
      'tinkubator/gremlin-dart in the TinkerPop tree or set '
      'IO_TEST_DIRECTORY',
    );
  }
  return dir;
}

Uint8List _fixture(String name) =>
    File('${_fixtureDir().path}/$name-v4.gbin').readAsBytesSync();

void main() {
  final reader = GraphBinaryReader();
  final writer = GraphBinaryWriter();

  test('every fixture has a model entry and every entry a fixture', () {
    final names = _fixtureDir()
        .listSync()
        .whereType<File>()
        .map((f) => f.uri.pathSegments.last)
        .where((n) => n.endsWith('-v4.gbin'))
        .map((n) => n.substring(0, n.length - '-v4.gbin'.length))
        .toSet();
    expect(names, hasLength(101));
    expect(model.keys.toSet(), names);
  });

  model.forEach((name, entry) {
    group(name, () {
      test('decodes to the model value', () async {
        final decoded = await reader.decodeValue(_fixture(name));
        _expectModel(decoded, entry.value, name);
      });

      if (entry.mode == FixtureMode.full) {
        test('the model value encodes to the fixture bytes', () {
          expect(writer.encodeValue(entry.value), _fixture(name));
        });
      }
    });
  });
}

// Compares [actual] with [expected] field by field and in order: the
// elements' ids, labels and properties, a path's labels, a map's entries and
// a set's members in the order the fixture holds them. Element and PDT
// equality alone would compare less (an element's == looks at its id only).
void _expectModel(Object? actual, Object? expected, String at) {
  Never mismatch(String what) => fail(
    '$at: $what\n  actual:   $actual (${actual.runtimeType})\n'
    '  expected: $expected (${expected.runtimeType})',
  );

  void same(Object? Function(Object?) part, String label) =>
      _expectModel(part(actual), part(expected), '$at.$label');

  void sameList(List<Object?> a, List<Object?> e, String label) {
    if (a.length != e.length) mismatch('$label has ${a.length} entries');
    for (var i = 0; i < e.length; i++) {
      _expectModel(a[i], e[i], '$at.$label[$i]');
    }
  }

  switch (expected) {
    case null:
      if (actual != null) mismatch('not null');
    case double():
      if (actual is! double) mismatch('not a double');
      if (expected.isNaN ? !actual.isNaN : actual != expected) {
        mismatch('different value');
      }
      if (actual.isNegative != expected.isNegative) mismatch('different sign');
    case Uint8List():
      if (actual is! Uint8List) mismatch('not a Uint8List');
      expect(actual, expected, reason: at);
    case Edge():
      if (actual is! Edge) mismatch('not an Edge');
      _expectElement(actual, expected, at);
      same((e) => (e as Edge).outV, 'outV');
      same((e) => (e as Edge).inV, 'inV');
    case VertexProperty():
      if (actual is! VertexProperty) mismatch('not a VertexProperty');
      _expectElement(actual, expected, at);
      same((e) => (e as VertexProperty).value, 'value');
    case Vertex():
      if (actual is! Vertex) mismatch('not a Vertex');
      _expectElement(actual, expected, at);
    case Property():
      if (actual is! Property) mismatch('not a Property');
      same((e) => (e as Property).key, 'key');
      same((e) => (e as Property).value, 'value');
    case Path():
      if (actual is! Path) mismatch('not a Path');
      sameList(actual.labels, expected.labels, 'labels');
      sameList(actual.objects, expected.objects, 'objects');
    case Graph():
      if (actual is! Graph) mismatch('not a Graph');
      sameList(actual.vertices, expected.vertices, 'vertices');
      sameList(actual.edges, expected.edges, 'edges');
    case Tree():
      if (actual is! Tree) mismatch('not a Tree');
      sameList(actual.keys.toList(), expected.keys.toList(), 'keys');
      sameList(actual.values.toList(), expected.values.toList(), 'children');
    case Map():
      if (actual is! Map || actual is Tree) mismatch('not a Map');
      sameList(actual.keys.toList(), expected.keys.toList(), 'keys');
      sameList(actual.values.toList(), expected.values.toList(), 'values');
    case Set():
      if (actual is! Set) mismatch('not a Set');
      sameList(actual.toList(), expected.toList(), 'members');
    case List():
      if (actual is! List) mismatch('not a List');
      sameList(actual, expected, 'members');
    case CompositePdt():
      if (actual is! CompositePdt) mismatch('not a CompositePdt');
      same((e) => (e as CompositePdt).name, 'name');
      same((e) => (e as CompositePdt).fields, 'fields');
    case PrimitivePdt():
      if (actual is! PrimitivePdt) mismatch('not a PrimitivePdt');
      same((e) => (e as PrimitivePdt).name, 'name');
      same((e) => (e as PrimitivePdt).value, 'value');
    default:
      if (actual.runtimeType != expected.runtimeType) mismatch('another type');
      if (actual != expected) mismatch('different value');
  }
}

void _expectElement(Element actual, Element expected, String at) {
  _expectModel(actual.id, expected.id, '$at.id');
  _expectModel(actual.labels.toList(), expected.labels.toList(), '$at.labels');
  _expectModel(actual.properties, expected.properties, '$at.properties');
}
