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
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:gremlin_dart/src/driver/client.dart';
import 'package:gremlin_dart/src/driver/cluster.dart';
import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/driver_remote_connection.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';
import 'package:test/test.dart';

void main() {
  group('ConnectionOptions defaults', () {
    test('connectTimeout 5 s, readTimeout none, idleTimeout 180 s, '
        'maxConnections 128', () {
      const options = ConnectionOptions();
      expect(options.connectTimeout, const Duration(seconds: 5));
      expect(options.readTimeout, isNull);
      expect(options.idleTimeout, const Duration(seconds: 180));
      expect(options.maxConnections, 128);
      expect(options.ssl, isNull);
    });

    test('copyWith keeps the fields it is not given', () {
      const base = ConnectionOptions(
        readTimeout: Duration(seconds: 2),
        maxConnections: 4,
      );
      final copy = base.copyWith(idleTimeout: const Duration(seconds: 9));
      expect(copy.readTimeout, const Duration(seconds: 2));
      expect(copy.maxConnections, 4);
      expect(copy.idleTimeout, const Duration(seconds: 9));
    });
  });

  group('invalid settings throw ArgumentError before any socket opens', () {
    late _CountingServer server;

    setUp(() async => server = await _CountingServer.start());
    tearDown(() => server.close());

    // Builds every public entry point that takes ConnectionOptions with
    // [options] and expects each to throw an ArgumentError whose text names
    // every one of [fields], with the server seeing no connection.
    Future<void> expectRejected(
      ConnectionOptions options,
      List<String> fields,
    ) async {
      final rejected = isA<ArgumentError>().having(
        (e) => e.toString(),
        'text',
        allOf([for (final f in fields) contains(f)]),
      );
      expect(() => Connection(server.url, options), throwsA(rejected));
      expect(() => Client(server.url, options), throwsA(rejected));
      expect(
        () => DriverRemoteConnection(server.url, options),
        throwsA(rejected),
      );
      expect(
        () => Cluster.build()
            .addContactPoint('127.0.0.1')
            .port(server.port)
            .path('/')
            .options(options)
            .create(),
        throwsA(rejected),
      );
      await server.expectNoConnections();
    }

    test('connectTimeout of zero', () async {
      await expectRejected(
        const ConnectionOptions(connectTimeout: Duration.zero),
        ['connectTimeout'],
      );
    });

    test('readTimeout of zero', () async {
      await expectRejected(
        const ConnectionOptions(readTimeout: Duration.zero),
        ['readTimeout'],
      );
    });

    test('negative readTimeout', () async {
      await expectRejected(
        const ConnectionOptions(readTimeout: Duration(milliseconds: -1)),
        ['readTimeout'],
      );
    });

    test('idleTimeout of zero', () async {
      await expectRejected(
        const ConnectionOptions(idleTimeout: Duration.zero),
        ['idleTimeout'],
      );
    });

    test('maxConnections of zero', () async {
      await expectRejected(const ConnectionOptions(maxConnections: 0), [
        'maxConnections',
      ]);
    });

    final pem = Uint8List.fromList(utf8.encode('-----BEGIN-----'));

    test('trusted certificates as bytes and as a path', () async {
      await expectRejected(
        ConnectionOptions(
          ssl: SslOptions(
            trustedCertificates: pem,
            trustedCertificatesPath: 'ca.pem',
          ),
        ),
        ['ssl.trustedCertificates', 'ssl.trustedCertificatesPath'],
      );
    });

    test('client certificate as bytes and as a path', () async {
      await expectRejected(
        ConnectionOptions(
          ssl: SslOptions(
            clientCertificate: pem,
            clientCertificatePath: 'client.pem',
            privateKeyPath: 'client.key',
          ),
        ),
        ['ssl.clientCertificate', 'ssl.clientCertificatePath'],
      );
    });

    test('private key as bytes and as a path', () async {
      await expectRejected(
        ConnectionOptions(
          ssl: SslOptions(
            clientCertificatePath: 'client.pem',
            privateKey: pem,
            privateKeyPath: 'client.key',
          ),
        ),
        ['ssl.privateKey', 'ssl.privateKeyPath'],
      );
    });

    test('client certificate without a private key', () async {
      await expectRejected(
        const ConnectionOptions(
          ssl: SslOptions(clientCertificatePath: 'client.pem'),
        ),
        ['ssl.clientCertificate', 'ssl.privateKey'],
      );
    });

    test('private key without a client certificate', () async {
      await expectRejected(
        const ConnectionOptions(ssl: SslOptions(privateKeyPath: 'client.key')),
        ['ssl.clientCertificate', 'ssl.privateKey'],
      );
    });

    test('privateKeyPassword without a private key', () async {
      await expectRejected(
        const ConnectionOptions(ssl: SslOptions(privateKeyPassword: 'secret')),
        ['ssl.privateKeyPassword'],
      );
    });

    test('skipCertificateVerification with trusted certificates', () async {
      await expectRejected(
        const ConnectionOptions(
          ssl: SslOptions(
            skipCertificateVerification: true,
            trustedCertificatesPath: 'ca.pem',
          ),
        ),
        ['ssl.skipCertificateVerification', 'ssl.trustedCertificates'],
      );
    });

    // Expects Connection, Client and DriverRemoteConnection to reject [url].
    Future<void> expectUrlRejected(String url) async {
      final rejected = isA<ArgumentError>().having(
        (e) => e.name,
        'name',
        'url',
      );
      expect(() => Connection(url), throwsA(rejected));
      expect(() => Client(url), throwsA(rejected));
      expect(() => DriverRemoteConnection(url), throwsA(rejected));
      await server.expectNoConnections();
    }

    test('URL with scheme ftp', () async {
      await expectUrlRejected('ftp://127.0.0.1:${server.port}/');
    });

    test('URL with no scheme', () async {
      await expectUrlRejected('127.0.0.1:${server.port}');
    });

    test('URL with no host', () async {
      await expectUrlRejected('http://');
    });

    test('URL with a fragment', () async {
      await expectUrlRejected('http://127.0.0.1:${server.port}/#g');
    });

    // Expects ClusterBuilder.create() to reject [contactPoint].
    Future<void> expectContactPointRejected(String contactPoint) async {
      expect(
        () => Cluster.build()
            .addContactPoint(contactPoint)
            .port(server.port)
            .path('/')
            .create(),
        throwsA(
          isA<ArgumentError>().having((e) => e.name, 'name', 'contactPoint'),
        ),
      );
      await server.expectNoConnections();
    }

    test('contact point with a scheme', () async {
      await expectContactPointRejected('http://127.0.0.1');
    });

    test('unbracketed IPv6 contact point', () async {
      await expectContactPointRejected('::1');
    });

    test('contact point with a port', () async {
      await expectContactPointRejected('127.0.0.1:${server.port}');
    });

    test('contact point with a path', () async {
      await expectContactPointRejected('localhost/gremlin');
    });

    test('valid contact points are accepted', () async {
      final cluster = Cluster.build().addContactPoints([
        'localhost',
        'h1.example.com',
        '10.0.0.1',
        '[::1]',
      ]).create();
      expect(cluster.hosts.map((h) => h.url), [
        'http://localhost:8182/gremlin',
        'http://h1.example.com:8182/gremlin',
        'http://10.0.0.1:8182/gremlin',
        'http://[::1]:8182/gremlin',
      ]);
      await cluster.close();
    });
  });

  group('transport failures give ConnectionException', () {
    final request = RequestMessage.build('g.V()').addG('g').create();

    test('a refused port, with the SocketException as cause', () async {
      final socket = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
      final port = socket.port;
      await socket.close();
      final url = 'http://127.0.0.1:$port/gremlin';
      final connection = Connection(url);
      addTearDown(connection.close);

      await expectLater(
        connection.submit(request),
        throwsA(
          isA<ConnectionException>()
              .having((e) => e.uri, 'uri', Uri.parse(url))
              .having((e) => e.cause, 'cause', isA<SocketException>()),
        ),
      );
      await expectLater(
        connection.stream(request).toList(),
        throwsA(isA<ConnectionException>()),
      );
    });

    test('a failed TLS handshake, with the TlsException as cause', () async {
      // A plain HTTP server cannot complete a TLS handshake.
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((req) => req.response.close());
      addTearDown(() => server.close(force: true));
      final connection = Connection('https://127.0.0.1:${server.port}/');
      addTearDown(connection.close);

      await expectLater(
        connection.submit(request),
        throwsA(
          isA<ConnectionException>().having(
            (e) => e.cause,
            'cause',
            isA<TlsException>(),
          ),
        ),
      );
    });

    group('readTimeout', () {
      late _StallingServer server;

      setUp(() async => server = await _StallingServer.start());
      tearDown(() => server.close());

      test('a 300 ms stall mid-body exceeds a 100 ms readTimeout', () async {
        final connection = Connection(
          server.url,
          const ConnectionOptions(readTimeout: Duration(milliseconds: 100)),
        );
        addTearDown(connection.close);

        await expectLater(
          connection.submit(request),
          throwsA(
            isA<ConnectionException>().having(
              (e) => e.cause,
              'cause',
              isA<TimeoutException>(),
            ),
          ),
        );
      });

      test(
        'with the default readTimeout the stalled response is read',
        () async {
          final connection = Connection(server.url);
          addTearDown(connection.close);

          final result = await connection.submit(request);
          expect(result.items, isEmpty);
        },
      );
    });
  });

  test('each removed name is an analyzer error', () async {
    const fixture = 'test/fixtures/removed_api_connection_options.dart';
    final lines = File(fixture).readAsLinesSync();
    final expected = <int>[
      for (var i = 0; i < lines.length; i++)
        if (lines[i].endsWith('// removed')) i + 1,
    ];
    expect(expected, hasLength(4));

    final result = await Process.run(Platform.resolvedExecutable, [
      'analyze',
      '--format=machine',
      fixture,
    ]);
    final errorLines = [
      for (final line in '${result.stdout}${result.stderr}'.split('\n'))
        if (line.startsWith('ERROR|')) int.parse(line.split('|')[4]),
    ]..sort();
    expect(errorLines, expected, reason: '${result.stdout}${result.stderr}');
  }, timeout: const Timeout(Duration(minutes: 5)));
}

/// Accepts TCP connections and counts them, without answering.
class _CountingServer {
  final ServerSocket _socket;
  final _accepted = <Socket>[];

  _CountingServer(this._socket) {
    _socket.listen(_accepted.add);
  }

  static Future<_CountingServer> start() async =>
      _CountingServer(await ServerSocket.bind(InternetAddress.loopbackIPv4, 0));

  int get port => _socket.port;

  String get url => 'http://127.0.0.1:$port/';

  Future<void> expectNoConnections() async {
    // Give a connection attempt, had one been made, time to arrive.
    await Future<void>.delayed(const Duration(milliseconds: 50));
    expect(_accepted, isEmpty, reason: 'no socket may be opened');
  }

  Future<void> close() async {
    for (final s in _accepted) {
      s.destroy();
    }
    await _socket.close();
  }
}

/// Answers every request with an empty GraphBinary success response, sending
/// the headers and the first bytes of the body, then pausing 300 ms before
/// the rest.
class _StallingServer {
  final ServerSocket _socket;

  _StallingServer(this._socket) {
    _socket.listen((client) {
      var answered = false;
      client.listen((_) async {
        if (answered) return;
        answered = true;
        final body = _emptySuccess();
        try {
          client.add(
            utf8.encode(
              'HTTP/1.1 200 OK\r\n'
              'Content-Type: application/vnd.graphbinary-v4.0\r\n'
              'Content-Length: ${body.length}\r\n'
              '\r\n',
            ),
          );
          client.add(body.sublist(0, 3));
          await client.flush();
          await Future<void>.delayed(const Duration(milliseconds: 300));
          client.add(body.sublist(3));
          await client.flush();
        } catch (_) {
          // The client went away, as the readTimeout test expects.
        }
      }, onError: (_) {});
    });
  }

  static Future<_StallingServer> start() async =>
      _StallingServer(await ServerSocket.bind(InternetAddress.loopbackIPv4, 0));

  String get url => 'http://127.0.0.1:${_socket.port}/';

  Future<void> close() => _socket.close();
}

/// A GraphBinary v4 response with no results and status 200.
Uint8List _emptySuccess() {
  final b = BytesBuilder();
  b.addByte(0x84); // version
  b.addByte(0x00); // not bulked
  b.add([0xFD, 0x00, 0x00]); // end-of-results marker
  b.add((ByteData(4)..setInt32(0, 200)).buffer.asUint8List());
  b.addByte(0x01); // null status message
  b.addByte(0x01); // null exception
  return b.takeBytes();
}
