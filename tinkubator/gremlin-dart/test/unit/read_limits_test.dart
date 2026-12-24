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
import 'dart:io' hide HttpRequest;
import 'dart:typed_data';

import 'package:test/test.dart';

import 'package:gremlin_dart/src/driver/client.dart';
import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/read_limits.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/process/traversal.dart';
import 'package:gremlin_dart/src/structure/graph.dart';

RequestMessage _message() => RequestMessage.build('g.V()').addG('g').create();

const _mib = 1024 * 1024;

void main() {
  late _FakeServer server;

  setUp(() async => server = await _FakeServer.start());
  tearDown(() => server.close());

  Connection connect([
    GraphBinaryReadLimits limits = const GraphBinaryReadLimits(),
  ]) {
    final connection = Connection(
      server.url,
      ConnectionOptions(compression: Compression.none, readLimits: limits),
    );
    addTearDown(connection.close);
    return connection;
  }

  // Submits [body] as a response and returns the results.
  Future<List<dynamic>> submit(
    List<int> body, [
    GraphBinaryReadLimits limits = const GraphBinaryReadLimits(),
  ]) async {
    server.body = body is Uint8List ? body : Uint8List.fromList(body);
    return (await connect(limits).submit(_message())).items;
  }

  Matcher limitError(String limit) => throwsA(
    isA<FormatException>().having(
      (e) => e.message,
      'message',
      allOf(contains(limit), contains('offset')),
    ),
  );

  Matcher truncation() => throwsA(
    isA<FormatException>().having(
      (e) => e.message,
      'message',
      contains('Unexpected end'),
    ),
  );

  group('maxValueLength', () {
    test(
      'a String of the default 64 MiB passes and one byte more fails',
      () async {
        final value = await submit(_bigResponse(0x03, 64 * _mib));
        expect((value.single as String).length, 64 * _mib);
        await expectLater(
          submit(_response([_stringPrefix(64 * _mib + 1)])),
          limitError('maxValueLength'),
        );
      },
    );

    test('a String of 10 bytes passes and 11 fail under 10', () async {
      const limits = GraphBinaryReadLimits(maxValueLength: 10);
      expect(await submit(_response([_string('a' * 10)]), limits), ['a' * 10]);
      await expectLater(
        submit(_response([_string('a' * 11)]), limits),
        limitError('maxValueLength'),
      );
    });

    test(
      'a Binary of the default 64 MiB passes and one byte more fails',
      () async {
        final value = await submit(_bigResponse(0x25, 64 * _mib));
        expect((value.single as Uint8List).length, 64 * _mib);
        await expectLater(
          submit(_response([_binaryPrefix(64 * _mib + 1)])),
          limitError('maxValueLength'),
        );
      },
    );

    test('a Binary of 10 bytes passes and 11 fail under 10', () async {
      const limits = GraphBinaryReadLimits(maxValueLength: 10);
      expect(
        (await submit(_response([_binary(10)]), limits)).single,
        hasLength(10),
      );
      await expectLater(
        submit(_response([_binary(11)]), limits),
        limitError('maxValueLength'),
      );
    });
  });

  group('maxBulkedListLength', () {
    test('a bulked list expanding to the default 2^24 passes and one more '
        'fails', () async {
      const half = 1 << 23;
      final value = await submit(
        _response([
          _bulkedList([(_int(1), half), (_int(2), half)]),
        ]),
      );
      expect(value.single, hasLength(1 << 24));
      await expectLater(
        submit(
          _response([
            _bulkedList([(_int(1), half), (_int(2), half + 1)]),
          ]),
        ),
        limitError('maxBulkedListLength'),
      );
    });

    test(
      'a bulked list expanding to 10 passes and 11 fails under 10',
      () async {
        const limits = GraphBinaryReadLimits(maxBulkedListLength: 10);
        expect(
          await submit(
            _response([
              _bulkedList([(_int(1), 4), (_int(2), 6)]),
            ]),
            limits,
          ),
          [List.filled(4, 1) + List.filled(6, 2)],
        );
        await expectLater(
          submit(
            _response([
              _bulkedList([(_int(1), 4), (_int(2), 7)]),
            ]),
            limits,
          ),
          limitError('maxBulkedListLength'),
        );
      },
    );

    test(
      'a result bulk of the default 2^24 passes and one more fails',
      () async {
        final value = await submit(_bulkedResponse([(_int(7), 1 << 24)]));
        expect(value, hasLength(1 << 24));
        await expectLater(
          submit(_bulkedResponse([(_int(7), (1 << 24) + 1)])),
          limitError('maxBulkedListLength'),
        );
      },
    );

    test('a result bulk of 10 passes and 11 fails under 10', () async {
      const limits = GraphBinaryReadLimits(maxBulkedListLength: 10);
      expect(
        await submit(_bulkedResponse([(_int(7), 10)]), limits),
        List.filled(10, 7),
      );
      await expectLater(
        submit(_bulkedResponse([(_int(7), 11)]), limits),
        limitError('maxBulkedListLength'),
      );
    });

    test('a result bulk of 2^62 fails without allocating', () async {
      final watch = Stopwatch()..start();
      await expectLater(
        submit(_bulkedResponse([(_int(7), 1 << 62)])),
        limitError('maxBulkedListLength'),
      );
      expect(watch.elapsed, lessThan(const Duration(seconds: 1)));
    });

    test('a bulk below 1 is a FormatException', () async {
      final bulkError = throwsA(
        isA<FormatException>().having(
          (e) => e.message,
          'message',
          contains('less than 1'),
        ),
      );
      await expectLater(
        submit(
          _response([
            _bulkedList([(_int(1), 0)]),
          ]),
        ),
        bulkError,
      );
      await expectLater(submit(_bulkedResponse([(_int(1), 0)])), bulkError);
      await expectLater(submit(_bulkedResponse([(_int(1), -1)])), bulkError);
    });
  });

  group('maxCollectionLength: 10', () {
    const limits = GraphBinaryReadLimits(maxCollectionLength: 10);

    // Each kind with a count of [n] and, when [members] is true, its n
    // members.
    final kinds = <String, List<int> Function(int n, bool members)>{
      'List': (n, members) => [
        ..._head(0x09, n),
        if (members)
          for (var i = 0; i < n; i++) ..._int(i),
      ],
      'Set': (n, members) => [
        ..._head(0x0B, n),
        if (members)
          for (var i = 0; i < n; i++) ..._int(i),
      ],
      'Map': (n, members) => [
        ..._head(0x0A, n),
        if (members)
          for (var i = 0; i < n; i++) ...[..._int(i), ..._int(i)],
      ],
      'BulkSet': (n, members) => [
        ..._head(0x2A, n),
        if (members)
          for (var i = 0; i < n; i++) ...[..._int(i), ..._int64(1)],
      ],
      'Path': (n, members) => [
        0x0E,
        0x00,
        // labels: a List of n empty Sets, then objects: a List of n Ints
        ..._head(0x09, n),
        if (members) ...[
          for (var i = 0; i < n; i++) ..._head(0x0B, 0),
          ..._head(0x09, n),
          for (var i = 0; i < n; i++) ..._int(i),
        ],
      ],
      'Tree': (n, members) => [
        ..._head(0x2B, n),
        if (members)
          for (var i = 0; i < n; i++) ...[..._int(i), ..._int32(0)],
      ],
      'Vertex property list': (n, members) => [
        0x11,
        0x00,
        ..._int(1),
        ..._int32(1),
        ..._string('person'),
        ..._head(0x09, n),
        if (members)
          for (var i = 0; i < n; i++) ..._vertexProperty(i),
      ],
      'List in a Map value': (n, members) => [
        ..._head(0x0A, 1),
        ..._string('k'),
        ..._head(0x09, n),
        if (members)
          for (var i = 0; i < n; i++) ..._int(i),
      ],
    };

    for (final MapEntry(key: kind, value: build) in kinds.entries) {
      test('$kind: a count of 10 passes', () async {
        final value = (await submit(
          _response([build(10, true)]),
          limits,
        )).single;
        final size = switch (value) {
          Path p => p.objects.length,
          Vertex v => v.properties.length,
          Map m when kind == 'List in a Map value' => (m['k'] as List).length,
          Map m => m.length,
          Iterable i => i.length,
          _ => throw StateError('unexpected $value'),
        };
        expect(size, 10);
      });

      test('$kind: a count of 11 fails before any member is read', () async {
        // The body ends after the count, so reading a member would give a
        // truncation error instead.
        await expectLater(
          submit([0x84, 0x00, ...build(11, false)], limits),
          limitError('maxCollectionLength'),
        );
      });
    }
  });

  group('maxNestingDepth', () {
    test('512 nested Lists pass and 513 fail by default', () async {
      expect(await submit(_response([_nestedLists(512)])), hasLength(1));
      await expectLater(
        submit(_response([_nestedLists(513)])),
        limitError('maxNestingDepth'),
      );
    });

    test('10 nested Lists pass and 11 fail under 10', () async {
      const limits = GraphBinaryReadLimits(maxNestingDepth: 10);
      expect(await submit(_response([_nestedLists(10)]), limits), hasLength(1));
      await expectLater(
        submit(_response([_nestedLists(11)]), limits),
        limitError('maxNestingDepth'),
      );
    });
  });

  group('maxDecodedValues: 10', () {
    const limits = GraphBinaryReadLimits(maxDecodedValues: 10);
    List<int> intList(int n) => [
      ..._head(0x09, n),
      for (var i = 0; i < n; i++) ..._int(i),
    ];

    test('a List of 9 Ints (10 values) passes and of 10 Ints fails', () async {
      expect(await submit(_response([intList(9)]), limits), hasLength(1));
      await expectLater(
        submit(_response([intList(10)]), limits),
        limitError('maxDecodedValues'),
      );
    });

    test(
      'in submit each result counts its bulk: 2 x 5 passes, 3 x 4 fails',
      () async {
        expect(
          await submit(_bulkedResponse([(_int(1), 5), (_int(2), 5)]), limits),
          hasLength(10),
        );
        await expectLater(
          submit(
            _bulkedResponse([(_int(1), 4), (_int(2), 4), (_int(3), 4)]),
            limits,
          ),
          limitError('maxDecodedValues'),
        );
      },
    );

    test('in stream each result is counted on its own', () async {
      server.body = _bulkedResponse([(_int(1), 4), (_int(2), 4), (_int(3), 4)]);
      final results = await connect(limits).stream(_message()).toList();
      expect(results.cast<Traverser>().map((t) => t.bulk), [4, 4, 4]);

      server.body = _response([intList(9), intList(9)]);
      expect(await connect(limits).stream(_message()).toList(), hasLength(2));

      server.body = _response([intList(10)]);
      await expectLater(
        connect(limits).stream(_message()).toList(),
        limitError('maxDecodedValues'),
      );
    });
  });

  group('maxResponseBytes: 1024', () {
    const limits = GraphBinaryReadLimits(maxResponseBytes: 1024);
    // 11 bytes of framing and status, and a String result of 6 + n bytes.
    List<int> body(int size) => _response([_string('a' * (size - 17))]);

    test('a body of 1024 bytes passes and of 1025 fails', () async {
      expect(body(1024), hasLength(1024));
      expect(await submit(body(1024), limits), ['a' * 1007]);
      await expectLater(
        submit(body(1025), limits),
        limitError('maxResponseBytes'),
      );
    });

    test('1025 bytes sent as 1025 one-byte writes fail the same way', () async {
      server.oneByteWrites = true;
      await expectLater(
        submit(body(1025), limits),
        limitError('maxResponseBytes'),
      );
    });

    test('a body still arriving fails once 1024 bytes are in', () async {
      // A List declaring 100000 Ints, whose members arrive slowly.
      var sent = 0;
      var stillSending = true;
      server.respond = (response) async {
        response.contentLength = 2 + 6 + 100000 * 6 + 9;
        response.add([0x84, 0x00, ..._head(0x09, 100000)]);
        sent += 8;
        try {
          for (var i = 0; i < 100000; i++) {
            response.add(_int(i));
            await response.flush();
            sent += 6;
            await Future<void>.delayed(const Duration(milliseconds: 2));
          }
        } catch (_) {
          // The client went away.
        } finally {
          stillSending = false;
        }
      };
      await expectLater(
        connect(limits).submit(_message()),
        limitError('maxResponseBytes'),
      );
      // The server had sent a small part of its 600017 bytes.
      expect(stillSending, isTrue);
      expect(sent, lessThan(100000));
    });

    test('a deflated body inflating to 64 MiB fails under 65536 with the '
        'buffer kept within it', () async {
      final inflated = Uint8List(64 * _mib)..[0] = 0x84;
      final deflated = ZLibEncoder(level: 9).convert(inflated);
      expect(deflated.length, lessThan(70 * 1024));
      server.body = Uint8List.fromList(deflated);
      server.deflate = true;
      final connection = Connection(
        server.url,
        const ConnectionOptions(
          readLimits: GraphBinaryReadLimits(maxResponseBytes: 65536),
        ),
      );
      addTearDown(connection.close);
      await expectLater(
        connection.submit(_message()),
        limitError('maxResponseBytes'),
      );
      expect(connection.largestResponseBuffer, lessThanOrEqualTo(65536));
    });
  });

  group('maxTopLevelValueBytes', () {
    test('10 Int results of 6 bytes each pass under 6', () async {
      expect(
        await submit(
          _response([for (var i = 0; i < 10; i++) _int(i)]),
          const GraphBinaryReadLimits(maxTopLevelValueBytes: 6),
        ),
        List.generate(10, (i) => i),
      );
    });

    test('under 100 a String result of 94 characters passes and of 95 '
        'fails', () async {
      const limits = GraphBinaryReadLimits(maxTopLevelValueBytes: 100);
      expect(await submit(_response([_string('a' * 94)]), limits), ['a' * 94]);
      await expectLater(
        submit(_response([_string('a' * 95)]), limits),
        limitError('maxTopLevelValueBytes'),
      );
    });

    test('in a bulked response an Int result and its bulk (16 bytes) pass '
        'under 16 and fail under 15', () async {
      final body = _bulkedResponse([(_int(1), 1), (_int(2), 1)]);
      expect(
        await submit(
          body,
          const GraphBinaryReadLimits(maxTopLevelValueBytes: 16),
        ),
        [1, 2],
      );
      await expectLater(
        submit(body, const GraphBinaryReadLimits(maxTopLevelValueBytes: 15)),
        limitError('maxTopLevelValueBytes'),
      );
    });
  });

  group('the socket of a failed response is destroyed', () {
    for (final chunked in [false, true]) {
      final framing = chunked ? 'a chunked body' : 'a Content-Length body';
      test('after a String length over maxValueLength in $framing', () async {
        server.chunked = chunked;
        final client = Client(
          server.url,
          const ConnectionOptions(compression: Compression.none),
        );
        addTearDown(client.close);

        server.body = _response([_stringPrefix(64 * _mib + 1)]);
        await expectLater(client.submit('g.V()'), limitError('maxValueLength'));

        server.body = _response([_int(1)]);
        expect((await client.submit('g.V()')).items, [1]);
        expect(server.requests, 2);
        expect(server.clientPorts.toSet(), hasLength(2));
      });
    }

    test('a response that decodes keeps its socket', () async {
      final client = Client(
        server.url,
        const ConnectionOptions(compression: Compression.none),
      );
      addTearDown(client.close);
      server.body = _response([_int(1)]);
      await client.submit('g.V()');
      await client.submit('g.V()');
      expect(server.clientPorts.toSet(), hasLength(1));
    });
  });

  test('a List declaring 2^31-1 members is not pre-allocated', () async {
    final watch = Stopwatch()..start();
    await expectLater(
      submit([
        0x84,
        0x00,
        ..._head(0x09, 2147483647),
      ], const GraphBinaryReadLimits(maxCollectionLength: 2147483647)),
      truncation(),
    );
    expect(watch.elapsed, lessThan(const Duration(seconds: 1)));
  });

  group('a limit below 1 throws ArgumentError when a Client is built', () {
    late ServerSocket socket;
    var accepted = 0;

    setUp(() async {
      accepted = 0;
      socket = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
      socket.listen((s) {
        accepted++;
        s.destroy();
      });
    });
    tearDown(() => socket.close());

    for (final (field, limits) in [
      ('maxValueLength', const GraphBinaryReadLimits(maxValueLength: 0)),
      (
        'maxCollectionLength',
        const GraphBinaryReadLimits(maxCollectionLength: 0),
      ),
      (
        'maxBulkedListLength',
        const GraphBinaryReadLimits(maxBulkedListLength: 0),
      ),
      ('maxNestingDepth', const GraphBinaryReadLimits(maxNestingDepth: 0)),
      ('maxDecodedValues', const GraphBinaryReadLimits(maxDecodedValues: 0)),
      (
        'maxTopLevelValueBytes',
        const GraphBinaryReadLimits(maxTopLevelValueBytes: 0),
      ),
      ('maxResponseBytes', const GraphBinaryReadLimits(maxResponseBytes: -1)),
    ]) {
      test(field, () async {
        expect(
          () => Client(
            'http://127.0.0.1:${socket.port}/gremlin',
            ConnectionOptions(readLimits: limits),
          ),
          throwsA(
            isA<ArgumentError>().having(
              (e) => e.name,
              'name',
              'readLimits.$field',
            ),
          ),
        );
        await Future<void>.delayed(const Duration(milliseconds: 50));
        expect(accepted, 0);
      });
    }
  });

  test('the defaults', () {
    const limits = GraphBinaryReadLimits();
    expect(limits.maxValueLength, 64 * _mib);
    expect(limits.maxBulkedListLength, 1 << 24);
    expect(limits.maxCollectionLength, 1 << 24);
    expect(limits.maxNestingDepth, 512);
    expect(limits.maxDecodedValues, 1 << 26);
    expect(limits.maxTopLevelValueBytes, 1 << 30);
    expect(limits.maxResponseBytes, 1 << 30);
    expect(identical(const ConnectionOptions().readLimits, limits), isTrue);
  });
}

/// Answers every request with [body]: with a Content-Length unless [chunked],
/// in one write unless [oneByteWrites], marked deflated when [deflate]; or
/// with [respond] when it is set.
class _FakeServer {
  final HttpServer _http;
  Uint8List body = Uint8List(0);
  bool chunked = false;
  bool oneByteWrites = false;
  bool deflate = false;
  Future<void> Function(HttpResponse response)? respond;
  int requests = 0;
  final List<int> clientPorts = [];

  _FakeServer(this._http) {
    _http.listen((req) async {
      requests++;
      clientPorts.add(req.connectionInfo!.remotePort);
      await req.drain<void>();
      final response = req.response;
      response.headers.contentType = ContentType.parse(
        'application/vnd.graphbinary-v4.0',
      );
      try {
        final respond = this.respond;
        if (respond != null) {
          await respond(response);
        } else {
          if (deflate) {
            response.headers.set(HttpHeaders.contentEncodingHeader, 'deflate');
          }
          if (!chunked) response.contentLength = body.length;
          if (oneByteWrites) {
            for (final byte in body) {
              response.add([byte]);
              await response.flush();
            }
          } else {
            response.add(body);
          }
        }
        await response.close();
      } catch (_) {
        // The client went away.
      }
    });
  }

  static Future<_FakeServer> start() async =>
      _FakeServer(await HttpServer.bind(InternetAddress.loopbackIPv4, 0));

  String get url => 'http://127.0.0.1:${_http.port}/gremlin';

  Future<void> close() => _http.close(force: true);
}

List<int> _int32(int v) => (ByteData(4)..setInt32(0, v)).buffer.asUint8List();

List<int> _int64(int v) => (ByteData(8)..setInt64(0, v)).buffer.asUint8List();

List<int> _int(int v) => [0x01, 0x00, ..._int32(v)];

List<int> _long(int v) => [0x02, 0x00, ..._int64(v)];

List<int> _string(String s) => [..._stringPrefix(s.length), ...s.codeUnits];

List<int> _stringPrefix(int length) => [0x03, 0x00, ..._int32(length)];

List<int> _binary(int length) => [
  ..._binaryPrefix(length),
  ...Uint8List(length),
];

List<int> _binaryPrefix(int length) => [0x25, 0x00, ..._int32(length)];

/// A type code, a value flag of 0 and a count.
List<int> _head(int type, int count) => [type, 0x00, ..._int32(count)];

List<int> _bulkedList(List<(List<int>, int)> entries) => [
  0x09,
  0x02,
  ..._int32(entries.length),
  for (final (value, bulk) in entries) ...[...value, ..._int64(bulk)],
];

List<int> _nestedLists(int depth) => [
  for (var i = 1; i < depth; i++) ..._head(0x09, 1),
  ..._head(0x09, 0),
];

List<int> _vertexProperty(int id) => [
  0x12,
  0x00,
  ..._int(id),
  ..._int32(1),
  ..._string('name'),
  ..._int(id),
  0xFE, 0x01, // parent: null
  0xFE, 0x01, // properties: null
];

const _status = [0xFD, 0x00, 0x00, 0x00, 0x00, 0x00, 200, 0x01, 0x01];

/// A response holding one String (type 0x03) or Binary (0x25) result of
/// [length] bytes of `a`.
Uint8List _bigResponse(int type, int length) {
  final b = BytesBuilder(copy: false)
    ..add([0x84, 0x00, type, 0x00, ..._int32(length)])
    ..add(Uint8List(length)..fillRange(0, length, 0x61))
    ..add(_status);
  return b.takeBytes();
}

/// A response holding [results], not bulked.
Uint8List _response(List<List<int>> results) =>
    Uint8List.fromList([0x84, 0x00, for (final r in results) ...r, ..._status]);

/// A bulked response holding each result with its bulk.
Uint8List _bulkedResponse(List<(List<int>, int)> results) =>
    Uint8List.fromList([
      0x84,
      0x01,
      for (final (value, bulk) in results) ...[...value, ..._long(bulk)],
      ..._status,
    ]);
