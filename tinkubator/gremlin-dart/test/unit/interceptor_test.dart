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

import 'package:gremlin_dart/src/driver/auth.dart';
import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/http_request.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/sigv4.dart';

RequestMessage _message() => RequestMessage.build('g.V()').addG('g').create();

void main() {
  // -------------------------------------------------------------------------
  // HttpRequest
  // -------------------------------------------------------------------------
  group('HttpRequest headers', () {
    HttpRequest request(Map<String, String> headers) =>
        HttpRequest('POST', Uri.parse('http://h/gremlin'), headers, _message());

    test('the constructor copies names in lower case, last write wins', () {
      final r = request({'Accept': 'a', 'X-One': '1', 'ACCEPT': 'b'});
      expect(r.headers.keys, ['accept', 'x-one']);
      expect(r.headers['accept'], 'b');
    });

    test('a write differing only in case replaces the value', () {
      final r = request({'content-type': 'application/vnd.graphbinary-v4.0'});
      r.headers['Content-Type'] = 'application/x-test';
      expect(r.headers, hasLength(1));
      expect(r.headers['CONTENT-TYPE'], 'application/x-test');
      expect(r.headers.keys, ['content-type']);
    });

    test('lookup, containsKey, remove, putIfAbsent and update ignore case', () {
      final r = request({'x-a': '1'});
      expect(r.headers.containsKey('X-A'), isTrue);
      expect(r.headers.putIfAbsent('X-A', () => '2'), '1');
      expect(r.headers.update('X-a', (v) => '$v+'), '1+');
      expect(r.headers['x-A'], '1+');
      expect(r.headers.remove('X-A'), '1+');
      expect(r.headers, isEmpty);
    });

    test('keys iterate in first-insertion order', () {
      final r = request({'b': '1', 'a': '2'});
      r.headers['C'] = '3';
      r.headers['B'] = '4';
      expect(r.headers.keys, ['b', 'a', 'c']);
    });
  });

  group('HttpRequest.serializeBody', () {
    test('a RequestMessage body becomes bytes; a second call returns them', () {
      final r = HttpRequest('POST', Uri.parse('http://h/'), {}, _message());
      final first = r.serializeBody();
      expect(r.body, same(first));
      expect(r.serializeBody(), same(first));
    });

    test('a Uint8List body is returned unchanged', () {
      final bytes = Uint8List.fromList([1, 2, 3]);
      final r = HttpRequest('POST', Uri.parse('http://h/'), {}, bytes);
      expect(r.serializeBody(), same(bytes));
    });

    test('any other body is an ArgumentError', () {
      final r = HttpRequest('POST', Uri.parse('http://h/'), {}, 'text');
      expect(
        r.serializeBody,
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'body')),
      );
    });
  });

  // -------------------------------------------------------------------------
  // Connection runs the interceptors, then auth, then sends
  // -------------------------------------------------------------------------
  group('Connection interceptors', () {
    late _RecordingServer server;

    setUp(() async {
      server = await _RecordingServer.start();
    });
    tearDown(() => server.close());

    Future<void> submit(ConnectionOptions options, [String path = '/']) async {
      final conn = Connection(server.url(path), options);
      try {
        await conn.submit(_message());
      } finally {
        await conn.close();
      }
    }

    test('run in list order with auth last', () async {
      final log = <String>[];
      await submit(
        ConnectionOptions(
          interceptors: [
            (r) async {
              await Future<void>.delayed(const Duration(milliseconds: 10));
              log.add('first');
              r.headers['x-first'] = '1';
            },
            (r) => log.add('second'),
          ],
          auth: (r) => log.add('auth'),
        ),
      );
      expect(log, ['first', 'second', 'auth']);
      expect(server.requests.single.headers['x-first'], ['1']);
    });

    test('a replaced URI is the one requested', () async {
      await submit(
        ConnectionOptions(
          interceptors: [(r) => r.uri = r.uri.replace(path: '/other')],
        ),
      );
      expect(server.requests.single.path, '/other');
    });

    test('a body replaced with bytes is sent as given', () async {
      final bytes = Uint8List.fromList([9, 8, 7, 6]);
      await submit(ConnectionOptions(interceptors: [(r) => r.body = bytes]));
      expect(server.requests.single.body, bytes);
    });

    test('an interceptor Content-Type replaces the driver one', () async {
      int? before;
      int? after;
      String? read;
      await submit(
        ConnectionOptions(
          interceptors: [
            (r) {
              before = r.headers.length;
              r.headers['Content-Type'] = 'application/x-test';
              after = r.headers.length;
              read = r.headers['CONTENT-TYPE'];
            },
          ],
        ),
      );
      expect(after, before);
      expect(read, 'application/x-test');
      expect(server.requests.single.headers['content-type'], [
        'application/x-test',
      ]);
    });

    test('Auth.sigv4 signs the path an interceptor set', () async {
      const creds = AwsCredentials(accessKeyId: 'AKID', secretAccessKey: 'S');
      await submit(
        ConnectionOptions(
          interceptors: [(r) => r.uri = r.uri.replace(path: '/signed')],
          auth: Auth.sigv4(
            region: 'r',
            service: 's',
            credentials: const StaticCredentialsProvider(creds),
          ),
        ),
      );
      final seen = server.requests.single;
      expect(seen.path, '/signed');
      final amzDate = seen.headers['x-amz-date']!.single;
      final expected = const SigV4Signer(region: 'r', service: 's').sign(
        method: 'POST',
        uri: Uri.parse(server.url('/signed')),
        headers: {'content-type': seen.headers['content-type']!.single},
        body: seen.body,
        accessKeyId: creds.accessKeyId,
        secretAccessKey: creds.secretAccessKey,
        now: _parseAmzDate(amzDate),
      );
      expect(seen.headers['authorization'], [expected['Authorization']]);
    });

    test('a custom credentials provider signs with its access key', () async {
      await submit(
        ConnectionOptions(
          auth: Auth.sigv4(
            region: 'r',
            service: 's',
            credentials: _CustomProvider(),
          ),
        ),
      );
      expect(
        server.requests.single.headers['authorization']!.single,
        contains('Credential=CUSTOMKEY/'),
      );
    });
  });

  // -------------------------------------------------------------------------
  // A request an interceptor left invalid is never sent
  // -------------------------------------------------------------------------
  group('Connection rejects an invalid intercepted request', () {
    late _CountingSocketServer server;

    setUp(() async {
      server = await _CountingSocketServer.start();
    });
    tearDown(() => server.close());

    final invalid = <String, void Function(HttpRequest)>{
      "method ''": (r) => r.method = '',
      "method 'PO ST'": (r) => r.method = 'PO ST',
      "method 'GET\\r\\n'": (r) => r.method = 'GET\r\n',
      'uri /gremlin': (r) => r.uri = Uri.parse('/gremlin'),
      'uri ftp://h/gremlin': (r) => r.uri = Uri.parse('ftp://h/gremlin'),
      'uri http:///gremlin': (r) => r.uri = Uri.parse('http:///gremlin'),
      'uri http://h/gremlin#f': (r) => r.uri = Uri.parse('http://h/gremlin#f'),
    };

    Future<void> expectRejected(
      ConnectionOptions options,
      String name, {
      int Function()? authRuns,
    }) async {
      final conn = Connection(server.url, options);
      addTearDown(conn.close);
      await expectLater(
        conn.submit(_message()),
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', name)),
      );
      // Give a connection that was wrongly opened time to arrive.
      await Future<void>.delayed(const Duration(milliseconds: 50));
      expect(server.connections, 0);
      if (authRuns != null) expect(authRuns(), 0);
    }

    for (final MapEntry(key: label, value: change) in invalid.entries) {
      final name = label.split(' ').first;

      test('a user interceptor setting $label: auth does not run', () async {
        var authRuns = 0;
        await expectRejected(
          ConnectionOptions(interceptors: [change], auth: (_) => authRuns++),
          name,
          authRuns: () => authRuns,
        );
      });

      test('an auth interceptor setting $label', () async {
        await expectRejected(ConnectionOptions(auth: change), name);
      });
    }

    test('a header value containing CR LF', () async {
      await expectRejected(
        ConnectionOptions(interceptors: [(r) => r.headers['x-a'] = 'a\r\nb']),
        'headers',
      );
    });

    test('a header name that is not a token', () async {
      await expectRejected(
        ConnectionOptions(interceptors: [(r) => r.headers['x a'] = 'v']),
        'headers',
      );
    });

    test('a String body', () async {
      await expectRejected(
        ConnectionOptions(interceptors: [(r) => r.body = 'text']),
        'body',
      );
    });

    test('an interceptor exception reaches the caller unchanged', () async {
      final error = StateError('interceptor failed');
      final conn = Connection(
        server.url,
        ConnectionOptions(interceptors: [(_) => throw error]),
      );
      addTearDown(conn.close);
      await expectLater(conn.submit(_message()), throwsA(same(error)));
      expect(server.connections, 0);
    });
  });

  // -------------------------------------------------------------------------
  // Fixtures analyzed against the package barrel
  // -------------------------------------------------------------------------
  Future<List<List<String>>> analyze(String fixture) async {
    final result = await Process.run(Platform.resolvedExecutable, [
      'analyze',
      '--format=machine',
      fixture,
    ]);
    return [
      for (final line in '${result.stdout}${result.stderr}'.split('\n'))
        if (RegExp(r'^(ERROR|WARNING|INFO)\|').hasMatch(line)) line.split('|'),
    ];
  }

  for (final fixture in [
    'test/fixtures/sigv4_consumer.dart',
    'test/fixtures/cluster_auth.dart',
  ]) {
    test('$fixture analyzes with no issues', () async {
      final issues = await analyze(fixture);
      expect(issues.map((i) => i.join('|')), isEmpty);
    }, timeout: const Timeout(Duration(minutes: 5)));
  }

  test('each removed authentication name is one analyzer error', () async {
    const fixture = 'test/fixtures/removed_api_auth.dart';
    final lines = File(fixture).readAsLinesSync();
    final expected = <int>[
      for (var i = 0; i < lines.length; i++)
        if (lines[i].endsWith('// removed')) i + 1,
    ];
    expect(expected, hasLength(6));

    final issues = await analyze(fixture);
    final errorLines = [
      for (final issue in issues)
        if (issue[0] == 'ERROR') int.parse(issue[4]),
    ]..sort();
    expect(errorLines, expected, reason: issues.join('\n'));
  }, timeout: const Timeout(Duration(minutes: 5)));
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

DateTime _parseAmzDate(String v) => DateTime.utc(
  int.parse(v.substring(0, 4)),
  int.parse(v.substring(4, 6)),
  int.parse(v.substring(6, 8)),
  int.parse(v.substring(9, 11)),
  int.parse(v.substring(11, 13)),
  int.parse(v.substring(13, 15)),
);

class _CustomProvider implements AwsCredentialsProvider {
  @override
  Future<AwsCredentials> resolve() async =>
      const AwsCredentials(accessKeyId: 'CUSTOMKEY', secretAccessKey: 'S');
}

class _SeenRequest {
  final String method;
  final String path;
  final Map<String, List<String>> headers;
  final Uint8List body;
  _SeenRequest(this.method, this.path, this.headers, this.body);
}

/// Records each request and answers it with an empty GraphBinary success.
class _RecordingServer {
  final HttpServer _server;
  final requests = <_SeenRequest>[];

  _RecordingServer(this._server) {
    _server.listen((req) async {
      final body = BytesBuilder(copy: false);
      await req.forEach(body.add);
      final headers = <String, List<String>>{};
      req.headers.forEach((name, values) => headers[name] = values);
      requests.add(
        _SeenRequest(req.method, req.uri.path, headers, body.takeBytes()),
      );
      final response = _successResponse();
      req.response
        ..statusCode = 200
        ..headers.contentType = ContentType.parse(
          'application/vnd.graphbinary-v4.0',
        )
        ..headers.contentLength = response.length
        ..add(response);
      await req.response.close();
    });
  }

  static Future<_RecordingServer> start() async =>
      _RecordingServer(await HttpServer.bind(InternetAddress.loopbackIPv4, 0));

  String url(String path) => 'http://127.0.0.1:${_server.port}$path';

  Future<void> close() => _server.close(force: true);
}

/// Counts accepted TCP connections and closes each at once.
class _CountingSocketServer {
  final ServerSocket _socket;
  int connections = 0;

  _CountingSocketServer(this._socket) {
    _socket.listen((s) {
      connections++;
      s.destroy();
    });
  }

  static Future<_CountingSocketServer> start() async => _CountingSocketServer(
    await ServerSocket.bind(InternetAddress.loopbackIPv4, 0),
  );

  String get url => 'http://127.0.0.1:${_socket.port}/gremlin';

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
