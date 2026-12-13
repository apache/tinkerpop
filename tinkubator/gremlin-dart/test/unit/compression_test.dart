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

import 'dart:io' hide HttpRequest;
import 'dart:typed_data';

import 'package:test/test.dart';

import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';
import 'package:gremlin_dart/src/version.dart';

RequestMessage _message() => RequestMessage.build('g.V()').addG('g').create();

void main() {
  late _FakeServer server;

  setUp(() async => server = await _FakeServer.start());
  tearDown(() => server.close());

  group('Compression.deflate (the default)', () {
    test('sends Accept-Encoding: deflate and inflates the body', () async {
      final connection = Connection(server.url);
      addTearDown(connection.close);

      final result = await connection.submit(_message());
      expect(server.acceptEncoding, ['deflate']);
      expect(server.deflated, isTrue);
      expect(result.items, List.generate(_count, (i) => i));
    });

    test('a corrupt deflate body gives ConnectionException', () async {
      server.corrupt = true;
      final connection = Connection(server.url);
      addTearDown(connection.close);

      await expectLater(
        connection.submit(_message()),
        throwsA(
          isA<ConnectionException>().having((e) => e.cause, 'cause', isNotNull),
        ),
      );
      // The socket is destroyed, not pooled: the next request opens a new
      // one.
      server.corrupt = false;
      await connection.submit(_message());
      expect(server.clientPorts, hasLength(2));
    });
  });

  group('Compression.none', () {
    test('sends no Accept-Encoding and reads the plain body', () async {
      final connection = Connection(
        server.url,
        const ConnectionOptions(compression: Compression.none),
      );
      addTearDown(connection.close);

      final result = await connection.submit(_message());
      expect(server.acceptEncoding, isNull);
      expect(server.deflated, isFalse);
      expect(result.items, List.generate(_count, (i) => i));
    });
  });

  group('User-Agent', () {
    test('is sent by default in the form the other drivers use', () async {
      final connection = Connection(server.url);
      addTearDown(connection.close);

      await connection.submit(_message());
      expect(server.userAgent, [Connection.userAgent]);
      expect(
        Connection.userAgent,
        matches(
          RegExp(
            r'^NotAvailable Gremlin-Dart\.' +
                RegExp.escape(gremlinDartVersion) +
                r' \d+\.\d+\.\d+\S* \S+\.\S+ \S+$',
          ),
        ),
      );
      expect(server.oldUserAgent, isNull);
    });

    test('is omitted with enableUserAgentOnConnect: false', () async {
      final connection = Connection(
        server.url,
        const ConnectionOptions(enableUserAgentOnConnect: false),
      );
      addTearDown(connection.close);

      await connection.submit(_message());
      expect(server.userAgent, isNull);
      expect(server.oldUserAgent, isNull);
    });

    test('carries the version in pubspec.yaml', () {
      final pubspec = File('pubspec.yaml').readAsStringSync();
      final version = RegExp(
        r'^version:\s*(\S+)',
        multiLine: true,
      ).firstMatch(pubspec)!.group(1);
      expect(gremlinDartVersion, version);
    });
  });
}

const _count = 20000;

/// Answers every request with [_count] Int results, deflated when the
/// request asks for deflate, and records the request's headers.
class _FakeServer {
  final HttpServer _http;
  List<String>? acceptEncoding;
  List<String>? userAgent;
  List<String>? oldUserAgent;
  bool deflated = false;
  bool corrupt = false;
  final Set<int> clientPorts = {};

  _FakeServer(this._http) {
    _http.listen((req) async {
      clientPorts.add(req.connectionInfo!.remotePort);
      acceptEncoding = req.headers[HttpHeaders.acceptEncodingHeader];
      userAgent = req.headers[HttpHeaders.userAgentHeader];
      oldUserAgent = req.headers['x-gremlin-useragent'];
      await req.drain<void>();
      final response = req.response;
      response.headers.contentType = ContentType.parse(
        'application/vnd.graphbinary-v4.0',
      );
      final body = _response();
      deflated = acceptEncoding?.contains('deflate') ?? false;
      if (deflated || corrupt) {
        response.headers.set(HttpHeaders.contentEncodingHeader, 'deflate');
      }
      if (corrupt) {
        // Not zlib data, sent in two parts so the client fails mid-body.
        deflated = true;
        response.add(List.filled(64, 0x55));
        await response.flush();
        await Future<void>.delayed(const Duration(milliseconds: 100));
        response.add(List.filled(64, 0x55));
      } else {
        response.add(deflated ? ZLibEncoder().convert(body) : body);
      }
      try {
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

/// A GraphBinary v4 response holding the Ints 0 to [_count] - 1.
Uint8List _response() {
  final b = BytesBuilder(copy: false);
  b.addByte(0x84); // version
  b.addByte(0x00); // flags: not bulked
  for (var i = 0; i < _count; i++) {
    b.addByte(0x01); // type: Int
    b.addByte(0x00); // value flag
    b.add((ByteData(4)..setInt32(0, i)).buffer.asUint8List());
  }
  b.addByte(0xFD); // marker: type byte
  b.addByte(0x00); // marker: value flag
  b.addByte(0x00); // marker: content byte
  b.add((ByteData(4)..setInt32(0, 200)).buffer.asUint8List());
  b.addByte(0x01); // null message
  b.addByte(0x01); // null exception
  return b.takeBytes();
}
