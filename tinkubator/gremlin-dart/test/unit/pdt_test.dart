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

import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/driver_remote_connection.dart';
import 'package:gremlin_dart/src/driver/read_limits.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/process/anonymous_traversal.dart';
import 'package:gremlin_dart/src/process/gremlin_lang.dart';
import 'package:gremlin_dart/src/process/gvalue.dart';
import 'package:gremlin_dart/src/structure/graph.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_reader.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_writer.dart';
import 'package:gremlin_dart/src/structure/pdt.dart';
import 'package:test/test.dart';

final class Point {
  final int x;
  final int y;
  Point(this.x, this.y);
}

final class Uint8 {
  final int value;
  Uint8(this.value);
}

final class Segment {
  final Point from;
  final Point to;
  Segment(this.from, this.to);
}

final class PointSubclass extends Point {
  PointSubclass(super.x, super.y);
}

void registerPoint(PdtRegistry registry, [String name = 'Point']) =>
    registry.register<Point>(
      name,
      fromFields: (f) => Point(f['x'] as int, f['y'] as int),
      toFields: (p) => {'x': p.x, 'y': p.y},
    );

void registerUint8(PdtRegistry registry) => registry.registerPrimitive<Uint8>(
  'Uint8',
  parse: (v) => Uint8(int.parse(v)),
  format: (u) => '${u.value}',
);

// The bytes of the shared *-v4.gbin fixtures in gremlin-test
// (structure/io/graphbinary/).
const _pointBytes = [
  ...[0xF0, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x05],
  ...[0x50, 0x6F, 0x69, 0x6E, 0x74, 0x0A, 0x00, 0x00],
  ...[0x00, 0x00, 0x02, 0x03, 0x00, 0x00, 0x00, 0x00],
  ...[0x01, 0x78, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01],
  ...[0x03, 0x00, 0x00, 0x00, 0x00, 0x01, 0x79, 0x01],
  ...[0x00, 0x00, 0x00, 0x00, 0x02],
];
const _uint8Bytes = [
  ...[0xF1, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x05],
  ...[0x55, 0x69, 0x6E, 0x74, 0x38, 0x03, 0x00, 0x00],
  ...[0x00, 0x00, 0x02, 0x31, 0x30],
];

Directory _graphBinaryFixtureDir() {
  final dir = Directory(
    Platform.environment['IO_TEST_DIRECTORY'] ??
        Platform.environment['GREMLIN_TEST_GRAPHBINARY'] ??
        '../../gremlin-test/src/main/resources/org/apache/tinkerpop/gremlin/'
            'structure/io/graphbinary',
  );
  if (!dir.existsSync()) {
    fail('gremlin-test GraphBinary fixtures not found at ${dir.path}');
  }
  return dir;
}

Uint8List _bytes(List<int> bytes) => Uint8List.fromList(bytes);

// A fully qualified String.
List<int> _string(String s) => [
  0x03,
  0x00,
  ...[0, 0, 0, s.length],
  ...s.codeUnits,
];

void main() {
  group('the shared PDT fixtures', () {
    test('match the files in gremlin-test', () {
      final dir = _graphBinaryFixtureDir();
      expect(
        File('${dir.path}/point-composite-pdt-v4.gbin').readAsBytesSync(),
        _pointBytes,
      );
      expect(
        File('${dir.path}/uint8-primitive-pdt-v4.gbin').readAsBytesSync(),
        _uint8Bytes,
      );
    });

    test('point-composite-pdt round-trips raw, byte for byte', () async {
      final value = await GraphBinaryReader().decodeValue(_bytes(_pointBytes));
      expect(value, isA<CompositePdt>());
      final pdt = value as CompositePdt;
      expect(pdt.name, 'Point');
      expect(pdt.fields, {'x': 1, 'y': 2});
      expect(GraphBinaryWriter().encodeValue(pdt), _pointBytes);
    });

    test('uint8-primitive-pdt round-trips raw, byte for byte', () async {
      final value = await GraphBinaryReader().decodeValue(_bytes(_uint8Bytes));
      expect(value, isA<PrimitivePdt>());
      final pdt = value as PrimitivePdt;
      expect(pdt.name, 'Uint8');
      expect(pdt.value, '10');
      expect(GraphBinaryWriter().encodeValue(pdt), _uint8Bytes);
    });

    test('both round-trip byte for byte through registered adapters', () async {
      final registry = PdtRegistry();
      registerPoint(registry);
      registerUint8(registry);
      final reader = GraphBinaryReader(const GraphBinaryReadLimits(), registry);
      final writer = GraphBinaryWriter(registry);

      final point = await reader.decodeValue(_bytes(_pointBytes));
      expect(point, isA<Point>());
      expect((point as Point).x, 1);
      expect(point.y, 2);
      expect(writer.encodeValue(point), _pointBytes);

      final uint8 = await reader.decodeValue(_bytes(_uint8Bytes));
      expect(uint8, isA<Uint8>());
      expect((uint8 as Uint8).value, 10);
      expect(writer.encodeValue(uint8), _uint8Bytes);
    });
  });

  group('CompositePdt', () {
    test('keeps an unmodifiable copy of its fields', () {
      final fields = <String, dynamic>{'x': 1};
      final pdt = CompositePdt('Point', fields);
      fields['y'] = 2;
      expect(pdt.fields, {'x': 1});
      expect(() => pdt.fields['z'] = 3, throwsUnsupportedError);
    });
  });

  group('PdtRegistry registration', () {
    test('rejects an empty name', () {
      expect(
        () => registerPoint(PdtRegistry(), ''),
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'name')),
      );
    });

    test('rejects a name already registered, of either kind', () {
      final registry = PdtRegistry();
      registerUint8(registry);
      expect(
        () => registry.register<Point>(
          'Uint8',
          fromFields: (f) => Point(0, 0),
          toFields: (p) => {},
        ),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            contains('already registered'),
          ),
        ),
      );
    });

    test('rejects a type already registered', () {
      final registry = PdtRegistry();
      registerPoint(registry);
      expect(
        () => registerPoint(registry, 'Point2'),
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'R')),
      );
      expect(
        () => registry.registerPrimitive<Point>(
          'Point3',
          parse: (v) => Point(0, 0),
          format: (p) => '',
        ),
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'R')),
      );
    });

    final unusable = <String, void Function(PdtRegistry)>{
      'Object': (r) => r.register<Object>(
        'point',
        fromFields: (f) => f,
        toFields: (v) => {},
      ),
      'Never': (r) => r.register<Never>(
        'point',
        fromFields: (f) => throw StateError('never'),
        toFields: (v) => {},
      ),
      'int': (r) =>
          r.register<int>('point', fromFields: (f) => 0, toFields: (v) => {}),
      'List<int>': (r) => r.register<List<int>>(
        'point',
        fromFields: (f) => [],
        toFields: (v) => {},
      ),
      'Vertex': (r) => r.register<Vertex>(
        'point',
        fromFields: (f) => Vertex(1, labels: const ['v']),
        toFields: (v) => {},
      ),
      'a primitive String': (r) => r.registerPrimitive<String>(
        'point',
        parse: (v) => v,
        format: (v) => v,
      ),
      'the inferred Map<String, dynamic>': (r) =>
          r.register('point', fromFields: (f) => f, toFields: (m) => m),
    };
    unusable.forEach((what, register) {
      test('rejects $what and stays unchanged', () async {
        final registry = PdtRegistry();
        expect(
          () => register(registry),
          throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'R')),
        );
        registerPoint(registry, 'point');
        final point = await GraphBinaryReader(
          const GraphBinaryReadLimits(),
          registry,
        ).decodeValue(GraphBinaryWriter(registry).encodeValue(Point(3, 4)));
        expect(point, isA<Point>());
      });
    });
  });

  group('writing', () {
    test('a value with no adapter throws an ArgumentError', () {
      final registry = PdtRegistry();
      registerUint8(registry);
      expect(
        () => GraphBinaryWriter(registry).encodeValue(Point(1, 2)),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            'Unsupported GraphBinary value: Point',
          ),
        ),
      );
    });

    test('matches the exact runtimeType, not a subclass', () {
      final registry = PdtRegistry();
      registerPoint(registry);
      expect(
        () => GraphBinaryWriter(registry).encodeValue(PointSubclass(1, 2)),
        throwsArgumentError,
      );
    });

    test('a toFields that throws gives an ArgumentError', () {
      final registry = PdtRegistry()
        ..register<Point>(
          'Point',
          fromFields: (f) => Point(0, 0),
          toFields: (p) => throw StateError('no fields'),
        );
      expect(
        () => GraphBinaryWriter(registry).encodeValue(Point(1, 2)),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            allOf(
              contains('PDT adapter for Point failed'),
              contains('no fields'),
            ),
          ),
        ),
      );
    });

    test('a format that throws gives an ArgumentError', () {
      final registry = PdtRegistry()
        ..registerPrimitive<Uint8>(
          'Uint8',
          parse: (v) => Uint8(0),
          format: (u) => throw StateError('no text'),
        );
      expect(
        () => GraphBinaryWriter(registry).encodeValue(Uint8(1)),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            contains('no text'),
          ),
        ),
      );
    });

    test('a toFields that throws sends no request', () async {
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      var requests = 0;
      server.listen((req) async {
        requests++;
        await req.response.close();
      });
      addTearDown(() => server.close(force: true));
      final registry = PdtRegistry()
        ..register<Point>(
          'Point',
          fromFields: (f) => Point(0, 0),
          toFields: (p) => throw StateError('no fields'),
        );
      final conn = Connection(
        'http://127.0.0.1:${server.port}/gremlin',
        ConnectionOptions(pdtRegistry: registry),
      );
      addTearDown(conn.close);
      final message = RequestMessage.build(
        'g.V()',
      ).addG('g').addField('point', Point(1, 2)).create();

      await expectLater(conn.submit(message), throwsArgumentError);
      expect(requests, 0);
    });
  });

  group('reading', () {
    test('an unknown name is read as the raw PDT', () async {
      final registry = PdtRegistry()
        ..register<Point>(
          'Other',
          fromFields: (f) => Point(0, 0),
          toFields: (p) => {},
        );
      final reader = GraphBinaryReader(const GraphBinaryReadLimits(), registry);
      expect(
        await reader.decodeValue(_bytes(_pointBytes)),
        isA<CompositePdt>(),
      );
      expect(
        await reader.decodeValue(_bytes(_uint8Bytes)),
        isA<PrimitivePdt>(),
      );
    });

    test('a fromFields that throws gives a FormatException', () {
      final registry = PdtRegistry()
        ..register<Point>(
          'Point',
          fromFields: (f) => throw StateError('bad point'),
          toFields: (p) => {},
        );
      expect(
        () => GraphBinaryReader(
          const GraphBinaryReadLimits(),
          registry,
        ).decodeValue(_bytes(_pointBytes)),
        throwsA(
          isA<FormatException>().having(
            (e) => e.message,
            'message',
            'PDT adapter for Point failed: Bad state: bad point',
          ),
        ),
      );
    });

    test('a parse that throws gives a FormatException', () {
      final registry = PdtRegistry()
        ..registerPrimitive<Uint8>(
          'Uint8',
          parse: (v) => throw StateError('bad uint8'),
          format: (u) => '',
        );
      expect(
        () => GraphBinaryReader(
          const GraphBinaryReadLimits(),
          registry,
        ).decodeValue(_bytes(_uint8Bytes)),
        throwsA(
          isA<FormatException>().having(
            (e) => e.message,
            'message',
            startsWith('PDT adapter for Uint8 failed:'),
          ),
        ),
      );
    });

    test('a name registered for the other kind gives a FormatException', () {
      final registry = PdtRegistry()
        ..registerPrimitive<Point>(
          'Point',
          parse: (v) => Point(0, 0),
          format: (p) => '',
        );
      expect(
        () => GraphBinaryReader(
          const GraphBinaryReadLimits(),
          registry,
        ).decodeValue(_bytes(_pointBytes)),
        throwsFormatException,
      );
    });

    test('nested PDT fields hydrate before the outer one', () async {
      final seen = <Object?>[];
      final registry = PdtRegistry();
      registerPoint(registry);
      registry.register<Segment>(
        'Segment',
        fromFields: (f) {
          seen.addAll([f['from'], f['to']]);
          return Segment(f['from'] as Point, f['to'] as Point);
        },
        toFields: (s) => {'from': s.from, 'to': s.to},
      );
      final writer = GraphBinaryWriter(registry);
      final bytes = writer.encodeValue(Segment(Point(1, 2), Point(3, 4)));

      final segment = await GraphBinaryReader(
        const GraphBinaryReadLimits(),
        registry,
      ).decodeValue(bytes);
      expect(segment, isA<Segment>());
      expect(seen, [isA<Point>(), isA<Point>()]);
      expect((segment as Segment).to.x, 3);
      expect(writer.encodeValue(segment), bytes);

      // With no adapter for the outer name, nested ones still hydrate.
      final rawOuter = PdtRegistry();
      registerPoint(rawOuter);
      final raw = await GraphBinaryReader(
        const GraphBinaryReadLimits(),
        rawOuter,
      ).decodeValue(bytes);
      expect(raw, isA<CompositePdt>());
      expect((raw as CompositePdt).fields['from'], isA<Point>());
    });

    test('a malformed raw PDT is a FormatException', () {
      final reader = GraphBinaryReader();
      for (final bytes in [
        [0xF0, 0x00, ..._string(''), 0x0A, 0x00, 0, 0, 0, 0],
        [0xF0, 0x00, 0x01, 0x00, 0, 0, 0, 1, 0x0A, 0x00, 0, 0, 0, 0],
        [0xF0, 0x00, ..._string('P'), ..._string('x')],
        [
          ...[0xF0, 0x00, ..._string('P'), 0x0A, 0x00, 0, 0, 0, 1],
          ...[0x01, 0x00, 0, 0, 0, 1, 0x01, 0x00, 0, 0, 0, 2],
        ],
        [0xF1, 0x00, ..._string('U'), 0x01, 0x00, 0, 0, 0, 10],
        [0xF1, 0x00, ..._string('U'), 0x03, 0x01],
      ]) {
        expect(
          () => reader.decodeValue(_bytes(bytes)),
          throwsFormatException,
          reason: '$bytes',
        );
      }
    });

    test('a Point in a response hydrates through the connection', () async {
      final response = [
        0x84, 0x00, ..._pointBytes, 0xFD, 0x00, 0x00, //
        0x00, 0x00, 0x00, 0xC8, 0x01, 0x01,
      ];
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((req) async {
        await req.drain<void>();
        req.response
          ..statusCode = 200
          ..headers.contentType = ContentType.parse(
            'application/vnd.graphbinary-v4.0',
          )
          ..add(response);
        await req.response.close();
      });
      addTearDown(() => server.close(force: true));
      final registry = PdtRegistry();
      registerPoint(registry);
      final conn = Connection(
        'http://127.0.0.1:${server.port}/gremlin',
        ConnectionOptions(pdtRegistry: registry, compression: Compression.none),
      );
      addTearDown(conn.close);

      final results = await conn.submit(
        RequestMessage.build('g.V()').addG('g').create(),
      );
      expect(results.items.single, isA<Point>());
      expect((results.items.single as Point).y, 2);
    });
  });
  group('GremlinLang rendering', () {
    test('a source from a DriverRemoteConnection renders registered types '
        'through its pdtRegistry', () async {
      final registry = PdtRegistry();
      registerPoint(registry);
      registerUint8(registry);
      final conn = DriverRemoteConnection(
        'http://127.0.0.1:1/gremlin',
        ConnectionOptions(pdtRegistry: registry),
      );
      addTearDown(conn.close);
      final g = traversal().with_(conn);

      expect(
        g.inject(Point(1, 2)).gremlinLang.getGremlin(),
        "g.inject(PDT('Point',['x':1,'y':2]))",
      );
      expect(
        g.V().has('a', Uint8(5)).gremlinLang.getGremlin(),
        "g.V().has('a',PDT('Uint8','5'))",
      );
    });

    test('a registered value among the fields of a CompositePdt is rendered '
        'through its adapter', () {
      final registry = PdtRegistry();
      registerPoint(registry);
      final gremlinLang = GremlinLang.withPdtRegistry(registry)
        ..addStep('inject', [
          CompositePdt('Segment', {'from': Point(1, 2), 'to': null}),
        ]);
      expect(
        gremlinLang.getGremlin(),
        "g.inject(PDT('Segment',['from':PDT('Point',['x':1,'y':2]),'to':null]))",
      );
    });

    test('an adapter that throws gives an ArgumentError and leaves the '
        'GremlinLang unchanged', () {
      final registry = PdtRegistry()
        ..register<Point>(
          'Point',
          fromFields: (f) => Point(0, 0),
          toFields: (p) => throw StateError('no fields'),
        );
      final gremlinLang = GremlinLang.withPdtRegistry(registry)..addStep('V');
      expect(
        () => gremlinLang.addStep('inject', [Point(1, 2)]),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            contains('no fields'),
          ),
        ),
      );
      expect(gremlinLang.getGremlin(), 'g.V()');
    });

    test('a GValue holding a registered type is sent as a PDT in the '
        'request parameters', () async {
      final bodies = <List<int>>[];
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((req) async {
        bodies.add(await req.expand((b) => b).toList());
        req.response.statusCode = 500;
        await req.response.close();
      });
      addTearDown(() => server.close(force: true));
      final registry = PdtRegistry();
      registerPoint(registry);
      final conn = DriverRemoteConnection(
        'http://127.0.0.1:${server.port}/gremlin',
        ConnectionOptions(pdtRegistry: registry, compression: Compression.none),
      );
      addTearDown(conn.close);
      final g = traversal().with_(conn);

      await expectLater(
        g.inject(GValue('p', Point(3, 4))).toList(),
        throwsA(isNot(isA<ArgumentError>())),
      );
      expect(bodies, hasLength(1));
      expect(
        String.fromCharCodes(bodies.single),
        contains("['p':PDT('Point',['x':3,'y':4])]"),
      );
    });

    test('a value of a registered type cannot be rendered without the '
        'registry', () {
      expect(
        () => GremlinLang().addStep('inject', [Point(1, 2)]),
        throwsArgumentError,
      );
    });
  });
}
