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

import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';

RequestMessage _message() => RequestMessage.build('g.V()').addG('g').create();

void main() {
  late _PoolServer server;

  setUp(() async => server = await _PoolServer.start());
  tearDown(() => server.close());

  group('Connection pooling', () {
    test('3 sequential requests use 1 connection', () async {
      final connection = Connection(server.url);
      addTearDown(connection.close);

      for (var i = 0; i < 3; i++) {
        await connection.submit(_message());
      }
      expect(server.requests, 3);
      expect(server.connections, 1);
    });

    test(
      '4 concurrent requests with maxConnections 2 use 2 connections',
      () async {
        server.delay = const Duration(milliseconds: 200);
        final connection = Connection(
          server.url,
          const ConnectionOptions(maxConnections: 2),
        );
        addTearDown(connection.close);

        final results = await Future.wait(
          List.generate(4, (_) => connection.submit(_message())),
        );
        expect(results, hasLength(4));
        expect(server.requests, 4);
        expect(server.connections, 2);
        expect(server.maxActive, 2);
      },
    );

    test('a 500 response followed by a request uses 1 connection', () async {
      final connection = Connection(server.url);
      addTearDown(connection.close);

      server.status = 500;
      await expectLater(
        connection.submit(_message()),
        throwsA(
          isA<ResponseException>().having((e) => e.statusCode, 'status', 500),
        ),
      );
      server.status = 200;
      await connection.submit(_message());
      expect(server.connections, 1);
    });

    test('idleTimeout 100 ms and a 300 ms pause use 2 connections', () async {
      final connection = Connection(
        server.url,
        const ConnectionOptions(idleTimeout: Duration(milliseconds: 100)),
      );
      addTearDown(connection.close);

      await connection.submit(_message());
      await Future<void>.delayed(const Duration(milliseconds: 300));
      await connection.submit(_message());
      expect(server.connections, 2);
    });

    test('a read timeout destroys the socket instead of pooling it', () async {
      final connection = Connection(
        server.url,
        const ConnectionOptions(readTimeout: Duration(milliseconds: 100)),
      );
      addTearDown(connection.close);

      server.delay = const Duration(milliseconds: 300);
      await expectLater(
        connection.submit(_message()),
        throwsA(isA<ConnectionException>()),
      );
      server.delay = Duration.zero;
      await connection.submit(_message());
      expect(server.connections, 2);
    });
  });

  test('a chunked response with trailing headers, as Gremlin Server sends, '
      'is read', () async {
    final socket = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    addTearDown(socket.close);
    socket.listen((client) {
      client.done.ignore();
      var answered = false;
      client.listen((_) async {
        if (answered) return;
        answered = true;
        final body = _successResponse();
        client
          ..add(
            'HTTP/1.1 200 OK\r\n'
                    'Content-Type: application/vnd.graphbinary-v4.0\r\n'
                    'Transfer-Encoding: chunked\r\n'
                    '\r\n'
                    '${body.length.toRadixString(16)}\r\n'
                .codeUnits,
          )
          ..add(body)
          ..add('\r\n0\r\ncode: 200\r\n\r\n'.codeUnits);
        await client.flush();
      }, onError: (_) {});
    });
    final connection = Connection('http://127.0.0.1:${socket.port}/gremlin');
    addTearDown(connection.close);

    final result = await connection.submit(_message());
    expect(result.items, isEmpty);
  });

  group('Connection.close()', () {
    late _StallServer stalling;

    setUp(() async => stalling = await _StallServer.start());
    tearDown(() => stalling.close());

    test('ends a request in flight with ConnectionException, then StateError, '
        'with 0 sockets left open', () async {
      final connection = Connection(stalling.url);

      final inFlight = expectLater(
        connection.submit(_message()),
        throwsA(isA<ConnectionException>()),
      );
      await stalling.firstRequest;
      await connection.close();
      await inFlight;

      await expectLater(
        connection.submit(_message()),
        throwsA(isA<StateError>()),
      );
      await expectLater(
        connection.stream(_message()).toList(),
        throwsA(isA<StateError>()),
      );
      expect(stalling.connections, 1);
      expect(await stalling.openSocketsSettled(), 0);
    });

    test('ends a request waiting for a free socket with ConnectionException, '
        'with 0 sockets left open', () async {
      final connection = Connection(
        stalling.url,
        const ConnectionOptions(maxConnections: 1),
      );

      final first = expectLater(
        connection.submit(_message()),
        throwsA(isA<ConnectionException>()),
      );
      final queued = expectLater(
        connection.submit(_message()),
        throwsA(isA<ConnectionException>()),
      );
      await stalling.firstRequest;
      await connection.close();
      await first;
      await queued;

      expect(stalling.connections, 1);
      expect(await stalling.openSocketsSettled(), 0);
    });
  });
}

/// Counts the TCP connections it accepts.
class _CountingServerSocket extends Stream<Socket> implements ServerSocket {
  final ServerSocket _inner;
  int accepted = 0;

  _CountingServerSocket(this._inner);

  @override
  StreamSubscription<Socket> listen(
    void Function(Socket event)? onData, {
    Function? onError,
    void Function()? onDone,
    bool? cancelOnError,
  }) => _inner
      .map((socket) {
        accepted++;
        return socket;
      })
      .listen(
        onData,
        onError: onError,
        onDone: onDone,
        cancelOnError: cancelOnError,
      );

  @override
  InternetAddress get address => _inner.address;

  @override
  int get port => _inner.port;

  @override
  Future<ServerSocket> close() async {
    await _inner.close();
    return this;
  }
}

/// Answers each request with an empty GraphBinary success, or [status] with a
/// JSON body, after [delay].
class _PoolServer {
  final _CountingServerSocket _socket;
  final HttpServer _http;
  int status = 200;
  Duration delay = Duration.zero;
  int requests = 0;
  int _active = 0;
  int maxActive = 0;

  _PoolServer(this._socket) : _http = HttpServer.listenOn(_socket) {
    _http.listen((req) async {
      requests++;
      _active++;
      if (_active > maxActive) maxActive = _active;
      try {
        await req.drain<void>();
        if (delay > Duration.zero) await Future<void>.delayed(delay);
        final Uint8List body;
        if (status == 200) {
          body = _successResponse();
          req.response.headers.contentType = ContentType.parse(
            'application/vnd.graphbinary-v4.0',
          );
        } else {
          body = Uint8List.fromList('{"message":"failed"}'.codeUnits);
          req.response.headers.contentType = ContentType.json;
        }
        req.response
          ..statusCode = status
          ..contentLength = body.length
          ..add(body);
        await req.response.close();
      } catch (_) {
        // The client went away.
      } finally {
        _active--;
      }
    });
  }

  static Future<_PoolServer> start() async => _PoolServer(
    _CountingServerSocket(
      await ServerSocket.bind(InternetAddress.loopbackIPv4, 0),
    ),
  );

  String get url => 'http://127.0.0.1:${_socket.port}/gremlin';

  int get connections => _socket.accepted;

  Future<void> close() => _http.close(force: true);
}

/// Answers the first bytes of each request with response headers and 1 of
/// 100 body bytes, then sends nothing more. Counts the TCP connections it
/// accepts and the ones the client has not closed.
class _StallServer {
  final ServerSocket _socket;
  final _first = Completer<void>();
  int connections = 0;
  int _open = 0;

  _StallServer(this._socket) {
    _socket.listen((client) {
      connections++;
      _open++;
      // The client resets the socket, which fails its sink.
      client.done.ignore();
      var answered = false;
      var closed = false;
      void gone() {
        if (closed) return;
        closed = true;
        _open--;
        client.destroy();
      }

      client.listen(
        (_) {
          if (answered) return;
          answered = true;
          client.add(
            'HTTP/1.1 200 OK\r\n'
                    'Content-Type: application/vnd.graphbinary-v4.0\r\n'
                    'Content-Length: 100\r\n'
                    '\r\n'
                    '\x84'
                .codeUnits,
          );
          if (!_first.isCompleted) _first.complete();
        },
        onError: (_) => gone(),
        onDone: gone,
      );
    });
  }

  static Future<_StallServer> start() async =>
      _StallServer(await ServerSocket.bind(InternetAddress.loopbackIPv4, 0));

  String get url => 'http://127.0.0.1:${_socket.port}/gremlin';

  Future<void> get firstRequest => _first.future;

  /// The number of accepted sockets the client has not closed, once its
  /// closes have had up to 2 s to arrive.
  Future<int> openSocketsSettled() async {
    for (var i = 0; i < 40 && _open > 0; i++) {
      await Future<void>.delayed(const Duration(milliseconds: 50));
    }
    return _open;
  }

  Future<void> close() => _socket.close();
}

/// A GraphBinary v4 response with no result data and status 200.
Uint8List _successResponse() {
  final b = BytesBuilder(copy: false);
  b.addByte(0x84); // version
  b.addByte(0x00); // flags: not bulked
  b.addByte(0xFD); // marker: type byte
  b.addByte(0x00); // marker: value flag
  b.addByte(0x00); // marker: content byte
  b.add((ByteData(4)..setInt32(0, 200, Endian.big)).buffer.asUint8List());
  b.addByte(0x01); // null message
  b.addByte(0x01); // null exception
  return b.takeBytes();
}
