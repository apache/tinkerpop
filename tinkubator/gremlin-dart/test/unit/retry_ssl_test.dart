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
import 'dart:convert';
import 'dart:typed_data';

import 'package:test/test.dart';

import 'package:gremlin_dart/src/driver/auth.dart';
import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/cluster.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';

void main() {
  // -------------------------------------------------------------------------
  // SslOptions
  // -------------------------------------------------------------------------
  group('SslOptions', () {
    test('default: no verification skip, no certs', () {
      const opts = SslOptions();
      expect(opts.skipCertificateVerification, isFalse);
      expect(opts.trustedCertificates, isNull);
      expect(opts.clientCertificate, isNull);
      expect(opts.privateKey, isNull);
    });

    test('skipCertificateVerification flag is stored', () {
      const opts = SslOptions(skipCertificateVerification: true);
      expect(opts.skipCertificateVerification, isTrue);
    });

    test('custom CA bytes are stored', () {
      final pem = Uint8List.fromList([0x2D, 0x2D, 0x2D]); // "---"
      final opts = SslOptions(trustedCertificates: pem);
      expect(opts.trustedCertificates, equals(pem));
    });

    test('path alternatives are stored', () {
      const opts = SslOptions(
        trustedCertificatesPath: '/etc/ssl/ca.pem',
        clientCertificatePath: '/etc/ssl/client.pem',
        privateKeyPath: '/etc/ssl/client.key',
        privateKeyPassword: 's3cret',
      );
      expect(opts.trustedCertificatesPath, '/etc/ssl/ca.pem');
      expect(opts.clientCertificatePath, '/etc/ssl/client.pem');
      expect(opts.privateKeyPath, '/etc/ssl/client.key');
      expect(opts.privateKeyPassword, 's3cret');
    });

    test('ConnectionOptions carries ssl field', () {
      const opts = ConnectionOptions(
        ssl: SslOptions(skipCertificateVerification: true),
      );
      expect(opts.ssl?.skipCertificateVerification, isTrue);
    });

    test('copyWith propagates ssl field', () {
      const base = ConnectionOptions();
      final copy = base.copyWith(
        ssl: const SslOptions(skipCertificateVerification: true),
      );
      expect(copy.ssl?.skipCertificateVerification, isTrue);
      expect(copy.traversalSource, 'g');
    });
  });

  // -------------------------------------------------------------------------
  // ClusterBuilder ssl helpers
  // -------------------------------------------------------------------------
  group('ClusterBuilder ssl', () {
    test('ssl() sets options.ssl on cluster', () {
      final cluster = Cluster.build()
          .ssl(const SslOptions(skipCertificateVerification: true))
          .create();
      expect(cluster.hosts, isNotEmpty);
      cluster.close();
    });

    test('ssl and enableSsl can be chained together', () {
      final cluster = Cluster.build()
          .addContactPoint('myhost')
          .ssl(const SslOptions(skipCertificateVerification: true))
          .enableSsl(true)
          .create();
      expect(cluster.toString(), contains('https://myhost'));
      cluster.close();
    });

    test('auth() with Auth.sigv4 builds cluster without errors', () {
      final auth = Auth.sigv4(
        credentials: StaticCredentialsProvider(
          const AwsCredentials(accessKeyId: 'AKID', secretAccessKey: 'SECRET'),
        ),
        region: 'service-region-1',
        service: 'service-name',
      );
      final cluster = Cluster.build().auth(auth).create();
      expect(cluster.hosts, isNotEmpty);
      cluster.close();
    });

    test('auth() with Auth.basic builds cluster without errors', () {
      final cluster = Cluster.build()
          .auth(Auth.basic('alice', 'secret'))
          .create();
      expect(cluster.hosts, isNotEmpty);
      cluster.close();
    });
  });

  // -------------------------------------------------------------------------
  // The driver never resends a request
  // -------------------------------------------------------------------------
  group('Connection does not resend a request', () {
    test('a 503 is not retried', () async {
      final server = await _StatusThenOkServer.start(
        failStatus: 503,
        failCount: 10,
      );
      addTearDown(server.close);
      final connection = Connection(server.url);
      addTearDown(connection.close);

      await expectLater(
        connection.submit(RequestMessage.build('g.V()').addG('g').create()),
        throwsA(isA<ResponseException>()),
      );
      expect(server.calls, 1);
    });
  });

  test('each removed retry name is an analyzer error', () async {
    const fixture = 'test/fixtures/removed_api_retry.dart';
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

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// In-process server that answers HTTP [failStatus] (with a GraphBinary error
/// body) to the first [failCount] requests, then a GraphBinary v4 empty-list
/// success response.
class _StatusThenOkServer {
  final HttpServer _server;
  final int failStatus;
  final int failCount;
  int calls = 0;

  _StatusThenOkServer(this._server, this.failStatus, this.failCount) {
    _server.listen((req) async {
      calls++;
      await req.drain<void>();
      final failing = calls <= failCount;
      final body = failing
          ? _statusResponse(failStatus, 'Service Unavailable')
          : _statusResponse(200, null);
      req.response
        ..statusCode = failing ? failStatus : 200
        ..headers.contentType = ContentType.parse(
          'application/vnd.graphbinary-v4.0',
        )
        ..headers.contentLength = body.length
        ..add(body);
      await req.response.close();
    });
  }

  static Future<_StatusThenOkServer> start({
    required int failStatus,
    required int failCount,
  }) async => _StatusThenOkServer(
    await HttpServer.bind(InternetAddress.loopbackIPv4, 0),
    failStatus,
    failCount,
  );

  String get url => 'http://127.0.0.1:${_server.port}/';

  Future<void> close() => _server.close(force: true);
}

/// A minimal GraphBinary v4 response envelope: no result data, just a status.
Uint8List _statusResponse(int code, String? message) {
  final b = BytesBuilder(copy: false);
  b.addByte(0x84); // version
  b.addByte(0x00); // flags: not bulked
  b.addByte(0xFD); // marker: type byte
  b.addByte(0x00); // marker: value flag
  b.addByte(0x00); // marker: content byte (readAny requires exactly 0x00)
  final codeBytes = ByteData(4)..setInt32(0, code, Endian.big);
  b.add(codeBytes.buffer.asUint8List());
  if (message == null) {
    b.addByte(0x01); // null message
  } else {
    b.addByte(0x00);
    final m = utf8.encode(message);
    final lenBytes = ByteData(4)..setInt32(0, m.length, Endian.big);
    b.add(lenBytes.buffer.asUint8List());
    b.add(m);
  }
  b.addByte(0x01); // null exception
  return b.takeBytes();
}
