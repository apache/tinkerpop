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

import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/driver_remote_connection.dart';
import 'package:gremlin_dart/src/driver/read_limits.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/response_body.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';
import 'package:gremlin_dart/src/process/anonymous_traversal.dart';
import 'package:gremlin_dart/src/process/traversal.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_reader.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_writer.dart';
import 'package:test/test.dart';

const _kib = 1024;
const _mib = 1024 * 1024;

// The bound on retained response storage for a maxResponseBytes of [max].
int _bound(int max) => max + _mib + 264192;

RequestMessage _message() => RequestMessage.build('g.V()').addG('g').create();

Matcher _limitError(String limit) => throwsA(
  isA<FormatException>().having(
    (e) => e.message,
    'message',
    allOf(contains(limit), contains('offset')),
  ),
);

void main() {
  late _FakeServer server;

  setUp(() async => server = await _FakeServer.start());
  tearDown(() => server.close());

  Connection connect({
    GraphBinaryReadLimits limits = const GraphBinaryReadLimits(),
    Compression compression = Compression.none,
  }) {
    final connection = Connection(
      server.url,
      ConnectionOptions(compression: compression, readLimits: limits),
    );
    addTearDown(connection.close);
    return connection;
  }

  group('a response split at every byte offset', () {
    final fixtures = _fixtureValues();
    final reader = GraphBinaryReader();
    final writer = GraphBinaryWriter();

    for (final bulked in [false, true]) {
      test('gives the same results, ${bulked ? '' : 'not '}bulked', () async {
        var compared = 0;
        for (final MapEntry(key: name, value: value) in fixtures.entries) {
          final body = Uint8List.fromList([
            0x84,
            bulked ? 0x01 : 0x00,
            ...value,
            if (bulked) ..._long(3),
            ...value,
            if (bulked) ..._long(1),
            ..._status,
          ]);
          final Map<String, dynamic> whole;
          try {
            whole = await reader.decodeResponse(body, perResult: true);
          } catch (e) {
            // A fixture the reader rejects is rejected the same way in
            // pieces.
            for (var split = 1; split < body.length; split++) {
              await expectLater(
                reader.readResponseStream(_split(body, split)).toList(),
                throwsA(
                  isA<Object>().having(
                    (x) => x.runtimeType,
                    'type',
                    e.runtimeType,
                  ),
                ),
                reason: '$name split at $split',
              );
              compared++;
            }
            continue;
          }
          final data = (whole['result'] as Map)['data'] as List;
          final expected = [
            for (final item in data)
              bulked ? (item['v'], item['bulk']) : (item, null),
          ];
          for (var split = 1; split < body.length; split++) {
            final results = await reader
                .readResponseStream(_split(body, split))
                .toList();
            expect(results, hasLength(expected.length), reason: name);
            for (var i = 0; i < results.length; i++) {
              final (value, bulk) = expected[i];
              var result = results[i];
              if (bulked) {
                expect(result, isA<Traverser<dynamic>>(), reason: name);
                expect((result as Traverser).bulk, bulk, reason: name);
                result = result.object;
              }
              expect(
                _form(writer, result),
                _form(writer, value),
                reason: '$name split at $split',
              );
            }
            compared++;
          }
        }
        expect(fixtures, isNotEmpty);
        expect(compared, greaterThan(1000));
      });
    }
  });

  group('results arrive as they are decoded', () {
    test('toStream() over inject(1, 2).fail() gives 1, 2 and then the '
        'error', () async {
      server.respond = (response) async {
        response.add([0x84, 0x00, ..._int(1), ..._int(2)]);
        response.add(_failure(500, 'boom'));
      };
      final connection = DriverRemoteConnection(
        server.url,
        const ConnectionOptions(compression: Compression.none),
      );
      addTearDown(connection.close);
      final g = traversal().with_(connection);

      final events = <Object?>[];
      final done = Completer<void>();
      g
          .inject(1, 2)
          .fail('boom')
          .toStream<int>()
          .listen(
            events.add,
            onError: (Object e) => events.add(e),
            onDone: done.complete,
          );
      await done.future;

      expect(events, hasLength(3));
      expect(events.take(2), [1, 2]);
      expect(
        events[2],
        isA<ResponseException>()
            .having((e) => e.statusCode, 'statusCode', 500)
            .having((e) => e.serverMessage, 'serverMessage', 'boom'),
      );
    });

    test('a result arrives before the server stalls and ends', () async {
      final stall = Completer<void>();
      server.respond = (response) async {
        response.add([0x84, 0x00, ..._int(7)]);
        await response.flush();
        await stall.future;
        response.add(_status);
      };
      final results = StreamIterator(connect().stream(_message()));
      expect(await results.moveNext(), isTrue);
      expect(results.current, 7);
      expect(stall.isCompleted, isFalse);
      stall.complete();
      expect(await results.moveNext(), isFalse);
    });

    test('cancelling after one result destroys the socket and the '
        'connection still works', () async {
      server.respond = (response) async {
        response.add([0x84, 0x00, ..._int(1)]);
        await response.flush();
        for (var i = 0; i < 1000; i++) {
          await Future<void>.delayed(const Duration(milliseconds: 5));
          response.add(_int(i));
          await response.flush();
        }
        response.add(_status);
      };
      final connection = connect();
      expect(await connection.stream(_message()).first, 1);

      server.respond = null;
      server.body = _response([_int(2)]);
      expect((await connection.submit(_message())).items, [2]);
      expect(server.requests, 2);
      expect(server.clientPorts.toSet(), hasLength(2));
    });

    test('a String length over maxValueLength fails without waiting for '
        'the bytes', () async {
      final stall = Completer<void>();
      addTearDown(() => stall.isCompleted ? null : stall.complete());
      server.respond = (response) async {
        response.add([0x84, 0x00, ..._stringPrefix(64 * _mib + 1)]);
        await response.flush();
        await stall.future;
      };
      await expectLater(
        connect().stream(_message()).toList(),
        _limitError('maxValueLength'),
      );
      expect(stall.isCompleted, isFalse);
    });
  });

  group('maxTopLevelValueBytes on the streaming path', () {
    test('10 Int results of 6 bytes each in one write pass under 6', () async {
      server.body = _response([for (var i = 0; i < 10; i++) _int(i)]);
      final results = await connect(
        limits: const GraphBinaryReadLimits(maxTopLevelValueBytes: 6),
      ).stream(_message()).toList();
      expect(results, [for (var i = 0; i < 10; i++) i]);
    });

    test('3 Int results in one chunk all pass under 6', () async {
      final results =
          await GraphBinaryReader(
                const GraphBinaryReadLimits(maxTopLevelValueBytes: 6),
              )
              .readResponseStream(
                Stream.value(_response([_int(1), _int(2), _int(3)])),
              )
              .toList();
      expect(results, [1, 2, 3]);
    });

    test('an 8-byte String between two Ints fails under 7 after the first '
        'Int', () async {
      final results = [];
      final reader = GraphBinaryReader(
        const GraphBinaryReadLimits(maxTopLevelValueBytes: 7),
      );
      await expectLater(
        reader
            .readResponseStream(
              Stream.value(_response([_int(1), _string('ab'), _int(3)])),
            )
            .forEach(results.add),
        _limitError('maxTopLevelValueBytes'),
      );
      expect(results, [1]);
    });

    test('one List past 1024 bytes fails while the server is still '
        'sending, in stream and submit', () async {
      for (final streaming in [true, false]) {
        final sending = _slowList(server);
        final connection = connect(
          limits: const GraphBinaryReadLimits(maxTopLevelValueBytes: 1024),
        );
        final result = streaming
            ? connection.stream(_message()).toList()
            : connection.submit(_message());
        await expectLater(result, _limitError('maxTopLevelValueBytes'));
        expect(sending.stillSending, isTrue);
        await sending.stop();
      }
      // Each failed response's socket was destroyed.
      expect(server.clientPorts.toSet(), hasLength(2));
    });
  });

  group('aggregate limits on the streaming path', () {
    test(
      'maxResponseBytes 1024: stream yields the results of the first '
      '1024 bytes and then fails while the server is still sending',
      () async {
        var stillSending = true;
        server.respond = (response) async {
          response.add([0x84, 0x00]);
          try {
            for (var i = 0; i < 300; i++) {
              response.add(_int(i));
              await response.flush();
              await Future<void>.delayed(const Duration(milliseconds: 2));
            }
            response.add(_status);
          } finally {
            stillSending = false;
          }
        };
        final results = [];
        await expectLater(
          connect(
            limits: const GraphBinaryReadLimits(maxResponseBytes: 1024),
          ).stream(_message()).forEach(results.add),
          _limitError('maxResponseBytes'),
        );
        expect(stillSending, isTrue);
        // 2 header bytes and 170 Ints fit in 1024 bytes.
        expect(results.length, lessThanOrEqualTo(170));
        expect(results.length, greaterThan(100));
        expect(results, [for (var i = 0; i < results.length; i++) i]);
      },
    );

    test('maxDecodedValues 1000: a List of 100000 Ints fails past member '
        '1000 while the server is still sending', () async {
      for (final streaming in [true, false]) {
        final sending = _slowList(server);
        final connection = connect(
          limits: const GraphBinaryReadLimits(maxDecodedValues: 1000),
        );
        final result = streaming
            ? connection.stream(_message()).toList()
            : connection.submit(_message());
        await expectLater(result, _limitError('maxDecodedValues'));
        expect(sending.stillSending, isTrue);
        await sending.stop();
      }
    });

    test('maxDecodedValues 1000: 2000 results of one Int all arrive in '
        'stream and fail in submit', () async {
      server.body = _response([for (var i = 0; i < 2000; i++) _int(i)]);
      const limits = GraphBinaryReadLimits(maxDecodedValues: 1000);
      expect(
        await connect(limits: limits).stream(_message()).toList(),
        hasLength(2000),
      );
      await expectLater(
        connect(limits: limits).submit(_message()),
        _limitError('maxDecodedValues'),
      );
    });
  });

  group('retained response storage', () {
    test('8 MiB of Int results in one write to a paused subscriber stays '
        'within the bound', () async {
      const max = 16 * _mib;
      final count = 8 * _mib ~/ 6;
      server.body = _intsResponse(count);
      final connection = connect(
        limits: const GraphBinaryReadLimits(maxResponseBytes: max),
      );
      final results = await _readPausing(connection.stream(_message()));
      final probe = connection.lastResponseBody!.probe;
      // The test reports what dart:io delivered, which it does not bound.
      // ignore: avoid_print
      print(
        'uncompressed: largest (b) ${probe.largestHeld}, largest in-flight '
        'chunk ${probe.largestInFlight}, largest total '
        '${probe.largestRetained}',
      );
      expect(probe.largestRetained, lessThanOrEqualTo(_bound(max)));
      expect(probe.largestQueued, lessThanOrEqualTo(_mib));
      expect(results, hasLength(count));
      expect(results.last, count - 1);
    });

    for (final (name, event) in [
      ('an 8 MiB chunk', Uint8List(8 * _mib)),
      ('a 64-byte view of an 8 MiB buffer', null),
    ]) {
      test('$name injected under maxResponseBytes 1 MiB is not kept', () async {
        final source = StreamController<List<int>>();
        var cancelled = false;
        source.onCancel = () => cancelled = true;
        final chunk =
            event ??
            (Uint8List.sublistView(Uint8List(8 * _mib), 0, 64)
              // A 64-byte response: one String of 47 characters.
              ..setAll(0, [0x84, 0x00, ..._string('a' * 47), ..._status]));
        final body = ResponseBody(
          source.stream,
          deflate: false,
          maxResponseBytes: _mib,
        );
        final counted = <ByteBuffer>[];
        body.probe.onCounted = counted.add;
        final results = GraphBinaryReader().readResults(body, perResult: true);
        source.add(chunk);
        if (event != null) {
          await expectLater(results.toList(), _limitError('maxResponseBytes'));
          expect(cancelled, isTrue);
        } else {
          // The backing buffer is larger than maxResponseBytes, the bytes
          // of the view are not: they are read from a copy.
          unawaited(source.close());
          expect(await results.toList(), ['a' * 47]);
        }
        expect(body.probe.largestInFlight, 8 * _mib);
        expect(body.probe.largestRetained, lessThanOrEqualTo(_bound(_mib)));
        expect(body.probe.retained, 0);
        expect(counted.where((b) => identical(b, chunk.buffer)), isEmpty);
      });
    }

    test('900 KiB chunks to a paused subscriber are held, counted and all '
        'read', () async {
      const max = 16 * _mib;
      final count = 4 * _mib ~/ 6;
      final bytes = _intsResponse(count);
      final chunks = [
        for (var i = 0; i < bytes.length; i += 900 * _kib)
          Uint8List(
            900 * _kib < bytes.length - i ? 900 * _kib : bytes.length - i,
          )..setRange(
            0,
            900 * _kib < bytes.length - i ? 900 * _kib : bytes.length - i,
            bytes,
            i,
          ),
      ];
      final source = StreamController<List<int>>();
      final body = ResponseBody(
        source.stream,
        deflate: false,
        maxResponseBytes: max,
      );
      final results = [];
      final subscription = GraphBinaryReader()
          .readResults(body, perResult: true)
          .listen(results.add);
      addTearDown(subscription.cancel);
      subscription.pause();
      var next = 0;
      while (!source.isPaused && next < chunks.length) {
        source.add(chunks[next++]);
        await Future<void>.delayed(Duration.zero);
      }
      expect(source.isPaused, isTrue);
      expect(body.probe.largestHeld, greaterThan(0));
      final done = subscription.asFuture<void>();
      subscription.resume();
      while (next < chunks.length) {
        source.add(chunks[next++]);
        await Future<void>.delayed(Duration.zero);
      }
      await source.close();
      await done;
      expect(results, hasLength(count));
      expect(body.probe.largestRetained, lessThanOrEqualTo(_bound(max)));
      expect(body.probe.largestQueued, lessThanOrEqualTo(_mib));
    });

    test('64 MiB of deflated Int results to a paused subscriber stays '
        'within the bound', () async {
      const max = 128 * _mib;
      final count = 64 * _mib ~/ 6;
      final deflated = ZLibEncoder().convert(_intsResponse(count, value: 0));
      server.body = Uint8List.fromList(deflated);
      server.deflate = true;
      final connection = connect(
        limits: const GraphBinaryReadLimits(maxResponseBytes: max),
        compression: Compression.deflate,
      );
      final results = await _readPausing(connection.stream(_message()));
      final probe = connection.lastResponseBody!.probe;
      // The test reports what dart:io delivered, which it does not bound.
      // ignore: avoid_print
      print(
        'deflate: ${deflated.length} bytes inflating to ${count * 6 + 11}; '
        'largest slice output ${probe.largestSliceOutput}, output at close '
        '${probe.outputAtClose}, largest total ${probe.largestRetained}',
      );
      expect(results, hasLength(count));
      expect(probe.largestRetained, lessThanOrEqualTo(_bound(max)));
      expect(probe.largestQueued, lessThanOrEqualTo(_mib));
      // The bound assumes a slice inflates to at most 1032 times its size,
      // all of it while the slice is fed.
      expect(
        probe.largestSliceOutput,
        lessThanOrEqualTo(ResponseBody.inflatedSliceBytes),
      );
      expect(probe.outputAtClose, 0);
    }, timeout: const Timeout(Duration(minutes: 5)));

    test('8 MiB in one write under maxResponseBytes 1 MiB fails and '
        'destroys the socket', () async {
      server.body = _intsResponse(8 * _mib ~/ 6);
      final connection = connect(
        limits: const GraphBinaryReadLimits(maxResponseBytes: _mib),
      );
      await expectLater(
        connection.stream(_message()).toList(),
        _limitError('maxResponseBytes'),
      );
      final probe = connection.lastResponseBody!.probe;
      // ignore: avoid_print
      print('over 1 MiB: largest in-flight chunk ${probe.largestInFlight}');
      expect(probe.largestRetained, lessThanOrEqualTo(_bound(_mib)));

      server.body = _response([_int(1)]);
      expect((await connection.submit(_message())).items, [1]);
      expect(server.clientPorts.toSet(), hasLength(2));
    });

    test('every queued block owns its buffer', () async {
      final source = StreamController<List<int>>();
      final body = ResponseBody(
        source.stream,
        deflate: false,
        maxResponseBytes: 16 * _mib,
      );
      final blocks = <Uint8List>[];
      body.probe.onCounted = (_) => blocks.addAll(body.queue.blocks);
      final bytes = _intsResponse(300000);
      source.add(Uint8List.sublistView(bytes, 0, 1000));
      source.add(Uint8List.sublistView(bytes, 1000));
      unawaited(source.close());
      final results = await GraphBinaryReader()
          .readResults(body, perResult: true)
          .toList();
      expect(results, hasLength(300000));
      expect(blocks, isNotEmpty);
      for (final block in blocks) {
        expect(block.offsetInBytes, 0);
        expect(block.buffer.lengthInBytes, block.lengthInBytes);
        expect(block.length, lessThanOrEqualTo(ResponseBody.blockBytes));
      }
    });
  });
}

// [body] in two chunks, split at [split].
Stream<List<int>> _split(Uint8List body, int split) => Stream.fromIterable([
  Uint8List.sublistView(body, 0, split),
  Uint8List.sublistView(body, split),
]);

// A value in a form that compares equal for equal values: its GraphBinary
// bytes, or its text when the writer cannot write it.
Object _form(GraphBinaryWriter writer, Object? value) {
  try {
    return writer.encodeValue(value);
  } catch (_) {
    return '$value';
  }
}

// Reads [results], pausing for 2 s after the first.
Future<List<dynamic>> _readPausing(Stream<dynamic> results) {
  final all = [];
  final done = Completer<List<dynamic>>();
  late final StreamSubscription<dynamic> subscription;
  subscription = results.listen(
    (result) {
      all.add(result);
      if (all.length == 1) {
        subscription.pause(Future<void>.delayed(const Duration(seconds: 2)));
      }
    },
    onError: done.completeError,
    onDone: () => done.complete(all),
  );
  return done.future.whenComplete(subscription.cancel);
}

// The values of gremlin-test's GraphBinary fixtures, by file name.
Map<String, Uint8List> _fixtureValues() {
  final dir = Directory(
    Platform.environment['IO_TEST_DIRECTORY'] ??
        Platform.environment['GREMLIN_TEST_GRAPHBINARY'] ??
        '../../gremlin-test/src/main/resources/org/apache/tinkerpop/gremlin/'
            'structure/io/graphbinary',
  );
  if (!dir.existsSync()) return {};
  final values = <String, Uint8List>{};
  for (final file
      in dir.listSync().whereType<File>().toList()
        ..sort((a, b) => a.path.compareTo(b.path))) {
    if (!file.path.endsWith('-v4.gbin')) continue;
    final bytes = file.readAsBytesSync();
    values[file.uri.pathSegments.last] = bytes;
  }
  return values;
}

/// Sends a List declaring 100000 Ints and then its members slowly.
class _SlowList {
  bool stillSending = true;
  final Completer<void> _stopped = Completer<void>();
  bool _stop = false;

  Future<void> stop() {
    _stop = true;
    return _stopped.future;
  }
}

_SlowList _slowList(_FakeServer server) {
  final sending = _SlowList();
  server.respond = (response) async {
    response.add([0x84, 0x00, 0x09, 0x00, ..._int32(100000)]);
    try {
      for (var i = 0; i < 100000 && !sending._stop; i++) {
        response.add(_int(i));
        await response.flush();
        await Future<void>.delayed(const Duration(milliseconds: 1));
      }
    } finally {
      sending.stillSending = false;
      sending._stopped.complete();
    }
  };
  return sending;
}

/// Answers every request with [body], marked deflated when [deflate], in one
/// write; or with [respond] when it is set.
class _FakeServer {
  final HttpServer _http;
  Uint8List body = Uint8List(0);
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
      // Each write reaches the client when it is flushed.
      response.bufferOutput = false;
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
          response.contentLength = body.length;
          response.add(body);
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

List<int> _int(int v) => [0x01, 0x00, ..._int32(v)];

List<int> _long(int v) => [
  0x02,
  0x00,
  ...(ByteData(8)..setInt64(0, v)).buffer.asUint8List(),
];

List<int> _stringPrefix(int length) => [0x03, 0x00, ..._int32(length)];

List<int> _string(String s) => [..._stringPrefix(s.length), ...s.codeUnits];

const _status = [0xFD, 0x00, 0x00, 0x00, 0x00, 0x00, 200, 0x01, 0x01];

List<int> _failure(int code, String message) => [
  0xFD,
  0x00,
  0x00,
  ..._int32(code),
  0x00,
  ..._int32(message.length),
  ...message.codeUnits,
  0x01,
];

Uint8List _response(List<List<int>> results) =>
    Uint8List.fromList([0x84, 0x00, for (final r in results) ...r, ..._status]);

/// A response of [count] Int results, each [value] or else its index.
Uint8List _intsResponse(int count, {int? value}) {
  final bytes = Uint8List(2 + count * 6 + _status.length);
  final data = ByteData.sublistView(bytes);
  bytes[0] = 0x84;
  for (var i = 0; i < count; i++) {
    bytes[2 + i * 6] = 0x01;
    data.setInt32(4 + i * 6, value ?? i);
  }
  bytes.setAll(2 + count * 6, _status);
  return bytes;
}
