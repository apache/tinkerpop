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

// The Dart value of every GraphBinary v4 fixture in gremlin-test
// (structure/io/graphbinary/<name>-v4.gbin). The values are those of the Java
// model that wrote the fixtures (gremlin-util Model.java), in the Dart types
// the reader returns for them.

import 'dart:convert';
import 'dart:typed_data';

import 'package:gremlin_dart/src/process/traversal.dart';
import 'package:gremlin_dart/src/structure/graph.dart';
import 'package:gremlin_dart/src/structure/pdt.dart';
import 'package:uuid/uuid_value.dart';

/// How model_test.dart checks a fixture.
enum FixtureMode {
  /// The fixture decodes to the model value, and the model value encodes to
  /// the fixture's bytes.
  full,

  /// The fixture decodes to the model value. The value cannot be written back
  /// to the same bytes because Dart has no type that keeps the difference.
  readOnly,
}

final class ModelEntry {
  final Object? value;
  final FixtureMode mode;

  ModelEntry(this.value) : mode = FixtureMode.full;

  ModelEntry.readOnly(this.value) : mode = FixtureMode.readOnly;
}

// The crew graph (TinkerFactory.generateTheCrew) as the reader returns its
// elements: every vertex with its properties, every edge with the vertices
// it joins.
Vertex _crewVertex(
  int id,
  String label,
  List<(int, String, String, List<Property<int>>)> properties,
) => Vertex(
  id,
  labels: [label],
  properties: [
    for (final (vpId, key, value, meta) in properties)
      VertexProperty(vpId, key, value, properties: meta),
  ],
);

final _marko = _crewVertex(1, 'person', [
  (0, 'name', 'marko', []),
  (6, 'location', 'san diego', [_p('startTime', 1997), _p('endTime', 2001)]),
  (7, 'location', 'santa cruz', [_p('startTime', 2001), _p('endTime', 2004)]),
  (8, 'location', 'brussels', [_p('startTime', 2004), _p('endTime', 2005)]),
  (9, 'location', 'santa fe', [_p('startTime', 2005)]),
]);
final _stephen = _crewVertex(7, 'person', [
  (1, 'name', 'stephen', []),
  (10, 'location', 'centreville', [_p('startTime', 1990), _p('endTime', 2000)]),
  (11, 'location', 'dulles', [_p('startTime', 2000), _p('endTime', 2006)]),
  (12, 'location', 'purcellville', [_p('startTime', 2006)]),
]);
final _matthias = _crewVertex(8, 'person', [
  (2, 'name', 'matthias', []),
  (13, 'location', 'bremen', [_p('startTime', 2004), _p('endTime', 2007)]),
  (14, 'location', 'baltimore', [_p('startTime', 2007), _p('endTime', 2011)]),
  (15, 'location', 'oakland', [_p('startTime', 2011), _p('endTime', 2014)]),
  (16, 'location', 'seattle', [_p('startTime', 2014)]),
]);
final _daniel = _crewVertex(9, 'person', [
  (3, 'name', 'daniel', []),
  (17, 'location', 'spremberg', [_p('startTime', 1982), _p('endTime', 2005)]),
  (
    18,
    'location',
    'kaiserslautern',
    [_p('startTime', 2005), _p('endTime', 2009)],
  ),
  (19, 'location', 'aachen', [_p('startTime', 2009)]),
]);
final _gremlin = _crewVertex(10, 'software', [(4, 'name', 'gremlin', [])]);
final _tinkergraph = _crewVertex(11, 'software', [
  (5, 'name', 'tinkergraph', []),
]);

Property<int> _p(String key, int value) => Property(key, value);

Edge _crewEdge(
  int id,
  Vertex outV,
  String label,
  Vertex inV, [
  List<Property<int>> properties = const [],
]) => Edge(id, outV, inV, labels: [label], properties: properties);

final _crewGraph = Graph(
  [_marko, _stephen, _matthias, _daniel, _gremlin, _tinkergraph],
  [
    _crewEdge(13, _marko, 'develops', _gremlin, [_p('since', 2009)]),
    _crewEdge(14, _marko, 'develops', _tinkergraph, [_p('since', 2010)]),
    _crewEdge(15, _marko, 'uses', _gremlin, [_p('skill', 4)]),
    _crewEdge(16, _marko, 'uses', _tinkergraph, [_p('skill', 5)]),
    _crewEdge(17, _stephen, 'develops', _gremlin, [_p('since', 2010)]),
    _crewEdge(18, _stephen, 'develops', _tinkergraph, [_p('since', 2011)]),
    _crewEdge(19, _stephen, 'uses', _gremlin, [_p('skill', 5)]),
    _crewEdge(20, _stephen, 'uses', _tinkergraph, [_p('skill', 4)]),
    _crewEdge(21, _matthias, 'develops', _gremlin, [_p('since', 2012)]),
    _crewEdge(22, _matthias, 'uses', _gremlin, [_p('skill', 3)]),
    _crewEdge(23, _matthias, 'uses', _tinkergraph, [_p('skill', 3)]),
    _crewEdge(24, _daniel, 'uses', _gremlin, [_p('skill', 5)]),
    _crewEdge(25, _daniel, 'uses', _tinkergraph, [_p('skill', 3)]),
    _crewEdge(26, _gremlin, 'traverses', _tinkergraph),
  ],
);

// The same vertices with no properties, as detach(element, false) writes them.
Vertex _bare(int id, String label) => Vertex(id, labels: [label]);

final _javaNaN = (ByteData(8)..setUint64(0, 0x7FF8000000000000)).getFloat64(0);

final _instant1481295 = DateTime.utc(1970, 1, 1, 0, 24, 41, 295);

final Map<String, ModelEntry> model = {
  // Double
  'max-double': ModelEntry(double.maxFinite),
  'min-double': ModelEntry(double.minPositive),
  'neg-max-double': ModelEntry(-double.maxFinite),
  'neg-min-double': ModelEntry(-double.minPositive),
  // Java's Double.NaN (0x7FF8000000000000); Dart's double.nan can have the
  // sign bit set, which is also a NaN but not the fixture's bytes.
  'nan-double': ModelEntry(_javaNaN),
  'pos-inf-double': ModelEntry(double.infinity),
  'neg-inf-double': ModelEntry(double.negativeInfinity),
  'neg-zero-double': ModelEntry(-0.0),

  // Numeric width: Dart has one int and one double type, so a Float reads as
  // a double and a Byte or Short as an int, and the writer writes them back
  // as Double and Int (it writes Float, Byte and Short only from the GFloat,
  // GByte and GShort wrappers). JS has the same limit and reads these without
  // writing them back (gremlin-js/gremlin-javascript/test/unit/graphbinary/
  // model-test.js:344,353).
  'max-float': ModelEntry.readOnly(3.4028234663852886e+38),
  'min-float': ModelEntry.readOnly(1.401298464324817e-45),
  'neg-max-float': ModelEntry.readOnly(-3.4028234663852886e+38),
  'neg-min-float': ModelEntry.readOnly(-1.401298464324817e-45),
  'nan-float': ModelEntry.readOnly(double.nan),
  'pos-inf-float': ModelEntry.readOnly(double.infinity),
  'neg-inf-float': ModelEntry.readOnly(double.negativeInfinity),
  'neg-zero-float': ModelEntry.readOnly(-0.0),
  'max-byte': ModelEntry.readOnly(127),
  'min-byte': ModelEntry.readOnly(-128),
  'max-short': ModelEntry.readOnly(32767),
  'min-short': ModelEntry.readOnly(-32768),

  // Int and Long
  'max-int': ModelEntry(2147483647),
  'min-int': ModelEntry(-2147483648),
  'max-long': ModelEntry(9223372036854775807),
  'min-long': ModelEntry(-9223372036854775807 - 1),

  // List, Map and Set
  'var-type-list': ModelEntry(<Object?>[1, 'person', true, null]),
  'empty-list': ModelEntry(<Object?>[]),
  'var-type-map': ModelEntry(<Object?, Object?>{
    null: null,
    <Object?>[1, 2, 3]: _instant1481295,
    'test': 123,
    _instant1481295: 'red',
  }),
  'empty-map': ModelEntry(<Object?, Object?>{}),
  // Ordered map: the reader keeps the order (Dart maps keep insertion order),
  // but a Dart map has no ordered flag, so the writer writes 0x00 for the
  // fixture's 0x02. JS has the same limit and reads it without writing it back
  // (model-test.js:344,353).
  'ordered-string-int-map': ModelEntry.readOnly(<Object?, Object?>{
    'delta': 4,
    'alpha': 1,
    'charlie': 3,
    'bravo': 2,
    'echo': 5,
    'foxtrot': 6,
  }),
  'var-type-set': ModelEntry(<Object?>{null, 2, 'person', true}),
  'empty-set': ModelEntry(<Object?>{}),

  // UUID
  'specified-uuid': ModelEntry(
    UuidValue.fromString('41d2e28a-20a4-4ab0-b379-d810dede3786'),
  ),
  'nil-uuid': ModelEntry(
    UuidValue.fromString('00000000-0000-0000-0000-000000000000'),
  ),

  // Enums
  'out-direction': ModelEntry(Direction.out),
  'id-t': ModelEntry(T.id),
  'merge-on-create': ModelEntry(Merge.onCreate),
  'merge-on-match': ModelEntry(Merge.onMatch),
  'merge-out-v': ModelEntry(Merge.outV),
  'merge-in-v': ModelEntry(Merge.inV),

  // Char
  'single-byte-char': ModelEntry(const GChar(0x61)),
  'two-byte-char': ModelEntry(const GChar(0x03A9)),
  'three-byte-char': ModelEntry(const GChar(0x20AC)),
  'four-byte-char': ModelEntry(const GChar(0x1F600)),

  // Null
  'unspecified-null': ModelEntry(null),
  // Typed null: a Dart null has no type, so the writer writes the unspecified
  // null (0xFE 0x01) for each of these. JS has the same limit and reads them
  // without writing them back (model-test.js:344,353).
  'null-int': ModelEntry.readOnly(null),
  'null-long': ModelEntry.readOnly(null),
  'null-string': ModelEntry.readOnly(null),
  'null-list': ModelEntry.readOnly(null),
  'null-map': ModelEntry.readOnly(null),
  'null-set': ModelEntry.readOnly(null),

  // Boolean and String
  'true-boolean': ModelEntry(true),
  'false-boolean': ModelEntry(false),
  'single-byte-string': ModelEntry('abc'),
  'mixed-string': ModelEntry('abc\u0391\u0392\u0393'),
  'empty-string': ModelEntry(''),

  // Tree
  // g.V(10).out().tree() on the crew graph. Numeric width: the vertex and
  // vertex property ids are Longs, read as Dart ints and written back as Ints
  // (see the Float fixtures above; JS model-test.js:344,353).
  'traversal-tree': ModelEntry.readOnly(
    Tree({
      _gremlin: Tree({_tinkergraph: Tree()}),
    }),
  ),
  'empty-tree': ModelEntry(Tree()),
  'tree-null-key': ModelEntry(Tree({null: Tree()})),
  'tree-mixed-key-types': ModelEntry(Tree({'name': Tree(), 123: Tree()})),
  'tree-deep-nesting': ModelEntry(
    Tree({
      'root': Tree({
        'branch': Tree({'leaf': Tree()}),
      }),
    }),
  ),

  // Edge
  'traversal-edge': ModelEntry(
    Edge(
      13,
      _bare(1, 'person'),
      _bare(10, 'software'),
      labels: ['develops'],
      properties: [_p('since', 2009)],
    ),
  ),
  'no-prop-edge': ModelEntry(
    Edge(13, _bare(1, 'person'), _bare(10, 'software'), labels: ['develops']),
  ),

  // Path
  'traversal-path': ModelEntry(
    Path(
      [[], [], []],
      [_bare(1, 'person'), _bare(10, 'software'), _bare(11, 'software')],
    ),
  ),
  'empty-path': ModelEntry(const Path([], [])),
  // Numeric width: the vertex property ids are Longs, read as Dart ints and
  // written back as Ints (see the Float fixtures above; JS
  // model-test.js:344,353).
  'prop-path': ModelEntry.readOnly(
    Path([[], [], []], [_marko, _gremlin, _tinkergraph]),
  ),
  'path-zero-labels': ModelEntry(const Path([[]], ['marko'])),
  'path-multiple-labels': ModelEntry(
    const Path(
      [
        ['a', 'b'],
      ],
      ['marko'],
    ),
  ),

  // Property
  'edge-property': ModelEntry(_p('since', 2009)),
  'null-property': ModelEntry(const Property<Object?>('', null)),

  // Graph
  // Numeric width: the vertex property ids are Longs, read as Dart ints and
  // written back as Ints (see the Float fixtures above; JS
  // model-test.js:344,353).
  'tinker-graph': ModelEntry.readOnly(_crewGraph),

  // Vertex
  // Numeric width: the vertex property ids are Longs, read as Dart ints and
  // written back as Ints (see the Float fixtures above; JS
  // model-test.js:344,353).
  'traversal-vertex': ModelEntry.readOnly(_marko),
  'no-prop-vertex': ModelEntry(_bare(1, 'person')),
  'multi-label-vertex': ModelEntry(Vertex(1, labels: ['person', 'employee'])),
  'empty-label-vertex': ModelEntry(Vertex(1, labels: [])),

  // VertexProperty
  // Numeric width: the id is a Long, read as a Dart int and written back as an
  // Int (see the Float fixtures above; JS model-test.js:344,353).
  'traversal-vertexproperty': ModelEntry.readOnly(
    VertexProperty(0, 'name', 'marko'),
  ),
  'meta-vertexproperty': ModelEntry(
    VertexProperty(
      1,
      'person',
      'stephen',
      properties: [const Property('a', 'b')],
    ),
  ),
  'set-cardinality-vertexproperty': ModelEntry(
    VertexProperty(
      1,
      'person',
      <Object?>{'stephen', 'marko'},
      properties: [const Property('a', 'b')],
    ),
  ),

  // BulkSet: the reader expands a bulked list into a plain list, as Dart has
  // no bulk set, so the writer writes a List. JS reads these into a plain
  // array the same way (model-test.js:344,353).
  'var-bulklist': ModelEntry.readOnly(<Object?>['marko', 'josh', 'josh']),
  'empty-bulklist': ModelEntry.readOnly(<Object?>[]),

  // BigDecimal
  'pos-bigdecimal': ModelEntry(
    GDecimal.parse('123.456789987654321123456789987654321'),
  ),
  'neg-bigdecimal': ModelEntry(
    GDecimal.parse('-123.456789987654321123456789987654321'),
  ),
  'zero-bigdecimal': ModelEntry(GDecimal(0, BigInt.zero)),
  'scale-zero-bigdecimal': ModelEntry(GDecimal(0, BigInt.from(1234))),
  'negative-scale-bigdecimal': ModelEntry(GDecimal(-2, BigInt.from(1234))),
  'small-decimal-bigdecimal': ModelEntry(GDecimal.parse('12.34')),

  // BigInteger
  'pos-biginteger': ModelEntry(
    BigInt.parse('123456789987654321123456789987654321'),
  ),
  'neg-biginteger': ModelEntry(
    BigInt.parse('-123456789987654321123456789987654321'),
  ),
  'zero-biginteger': ModelEntry(BigInt.zero),
  'sign-boundary-pos-biginteger': ModelEntry(BigInt.from(128)),
  'sign-boundary-neg-biginteger': ModelEntry(BigInt.from(-129)),

  // Provider-defined types
  'uint8-primitive-pdt': ModelEntry(PrimitivePdt('Uint8', '10')),
  'point-composite-pdt': ModelEntry(CompositePdt('Point', {'x': 1, 'y': 2})),

  // Binary
  'empty-binary': ModelEntry(Uint8List(0)),
  'str-binary': ModelEntry(
    Uint8List.fromList(utf8.encode('some bytes for you')),
  ),

  // Duration: a Dart Duration when it holds the value exactly, else a
  // GDuration of seconds and nanoseconds.
  'zero-duration': ModelEntry(Duration.zero),
  'forever-duration': ModelEntry(GDuration(9223372036854775807, 999999999)),
  'positive-duration': ModelEntry(const Duration(seconds: 123)),
  'negative-duration': ModelEntry(const Duration(seconds: -123)),
  'nanos-duration': ModelEntry(GDuration(123, 456789)),

  // OffsetDateTime outside the range of a Dart DateTime, as a GDateTime
  'max-offsetdatetime': ModelEntry(
    GDateTime(999999999, 12, 31, 86399999999999, -64800),
  ),
  'min-offsetdatetime': ModelEntry(GDateTime(-999999999, 1, 1, 0, 64800)),
};
