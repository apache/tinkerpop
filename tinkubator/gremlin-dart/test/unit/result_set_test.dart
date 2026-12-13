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

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';

void main() {
  group('ResultSet tests streaming, bulking and error completion', () {
    late HttpServer server;
    // Writes the response body of each request; set by each test.
    late Future<void> Function(HttpResponse response) respond;

    setUp(() async {
      server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((request) async {
        await request.drain<void>();
        final response = request.response
          ..bufferOutput = false
          ..headers.contentType = ContentType.parse(
            'application/vnd.graphbinary-v4.0',
          )
          ..headers.set('x-transaction-id', 'tx-1');
        try {
          await respond(response);
          await response.close();
        } catch (_) {
          // The client went away.
        }
      });
    });
    tearDown(() => server.close(force: true));

    Client client() {
      final c = Client(
        'http://127.0.0.1:${server.port}/gremlin',
        const ConnectionOptions(compression: Compression.none),
      );
      addTearDown(c.close);
      return c;
    }

    void body(List<int> bytes) =>
        respond = (response) async => response.add(bytes);

    test('submit gives every result in order, with the response '
        'attributes', () async {
      body([..._header(false), ..._int(1), ..._string('a'), ..._ok]);
      final rs = await client().submit('g.inject(1,"a")');
      expect(rs.items, [1, 'a']);
      expect(rs.length, 2);
      expect(rs.isEmpty, isFalse);
      expect(rs[0], 1);
      expect(rs[1], 'a');
      expect(rs.attributes['transactionId'], 'tx-1');
    });

    test('submit of a response with no results gives an empty set', () async {
      body([..._header(false), ..._ok]);
      final rs = await client().submit('g.V()');
      expect(rs.items, isEmpty);
      expect(rs.isEmpty, isTrue);
      expect(rs.length, 0);
    });

    test('submit repeats a bulked result bulk times', () async {
      body([
        ..._header(true),
        ..._int(7),
        ..._long(3),
        ..._string('x'),
        ..._long(1),
        ..._ok,
      ]);
      final rs = await client().submit('g.V()');
      expect(rs.items, [7, 7, 7, 'x']);
    });

    test('stream gives a bulked result once, as a Traverser with its '
        'bulk', () async {
      body([
        ..._header(true),
        ..._int(7),
        ..._long(3),
        ..._string('x'),
        ..._long(1),
        ..._ok,
      ]);
      final results = await client().stream('g.V()').toList();
      expect(results, hasLength(2));
      expect(
        results[0],
        isA<Traverser<dynamic>>()
            .having((t) => t.object, 'object', 7)
            .having((t) => t.bulk, 'bulk', 3),
      );
      expect(
        results[1],
        isA<Traverser<dynamic>>()
            .having((t) => t.object, 'object', 'x')
            .having((t) => t.bulk, 'bulk', 1),
      );
    });

    test('stream gives a result before the rest of the response '
        'arrives', () async {
      final rest = Completer<void>();
      addTearDown(() => rest.isCompleted ? null : rest.complete());
      respond = (response) async {
        response.add([..._header(false), ..._int(1)]);
        await response.flush();
        await rest.future;
        response.add([..._int(2), ..._ok]);
      };
      final results = StreamIterator(client().stream('g.V()'));
      expect(await results.moveNext(), isTrue);
      expect(results.current, 1);
      expect(rest.isCompleted, isFalse);
      rest.complete();
      expect(await results.moveNext(), isTrue);
      expect(results.current, 2);
      expect(await results.moveNext(), isFalse);
    });

    test('stream delivers the results before a failure status and then ends '
        'with a ResponseException', () async {
      body([
        ..._header(false),
        ..._int(1),
        ..._int(2),
        ..._failure(500, 'boom', 'java.lang.IllegalStateException'),
      ]);
      final events = <Object?>[];
      final done = Completer<void>();
      client()
          .stream('g.V()')
          .listen(events.add, onError: events.add, onDone: done.complete);
      await done.future;
      expect(events.take(2), [1, 2]);
      expect(events, hasLength(3));
      expect(
        events[2],
        isA<ResponseException>()
            .having((e) => e.statusCode, 'statusCode', 500)
            .having((e) => e.serverMessage, 'serverMessage', 'boom')
            .having(
              (e) => e.serverException,
              'serverException',
              'java.lang.IllegalStateException',
            ),
      );
    });

    test('submit completes with the ResponseException of a failure status '
        'after results', () async {
      body([..._header(false), ..._int(1), ..._failure(597, 'bad', null)]);
      await expectLater(
        client().submit('g.V()'),
        throwsA(
          isA<ResponseException>()
              .having((e) => e.statusCode, 'statusCode', 597)
              .having((e) => e.serverMessage, 'serverMessage', 'bad'),
        ),
      );
    });

    test('the client works after a failed response', () async {
      final c = client();
      body([..._header(false), ..._failure(500, 'boom', null)]);
      await expectLater(c.submit('g.V()'), throwsA(isA<ResponseException>()));
      body([..._header(false), ..._int(3), ..._ok]);
      expect((await c.submit('g.V()')).items, [3]);
    });
  });
}

List<int> _header(bool bulked) => [0x84, bulked ? 0x01 : 0x00];

List<int> _int32(int v) => (ByteData(4)..setInt32(0, v)).buffer.asUint8List();

List<int> _int(int v) => [0x01, 0x00, ..._int32(v)];

List<int> _long(int v) => [
  0x02,
  0x00,
  ...(ByteData(8)..setInt64(0, v)).buffer.asUint8List(),
];

List<int> _string(String s) => [
  0x03,
  0x00,
  ..._int32(s.length),
  ...s.codeUnits,
];

// The end marker and a status of 200 with no message or exception.
const _ok = [0xFD, 0x00, 0x00, 0x00, 0x00, 0x00, 200, 0x01, 0x01];

// The end marker and a failure status: code, message and exception.
List<int> _failure(int code, String message, String? exception) => [
  0xFD,
  0x00,
  0x00,
  ..._int32(code),
  0x00,
  ..._int32(message.length),
  ...message.codeUnits,
  if (exception == null) 0x01 else ...[0x00, ..._int32(exception.length)],
  if (exception != null) ...exception.codeUnits,
];
