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

import 'package:test/test.dart';

import 'package:gremlin_dart/src/driver/cluster.dart';
import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/http_request.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';
import 'package:gremlin_dart/src/driver/transaction.dart';
import 'package:gremlin_dart/src/process/gremlin_lang.dart';

void main() {
  // -------------------------------------------------------------------------
  // ClusterBuilder
  // -------------------------------------------------------------------------
  group('ClusterBuilder', () {
    test('defaults to localhost:8182/gremlin', () {
      final cluster = Cluster.build().create();
      expect(cluster.toString(), contains('localhost:8182/gremlin'));
      cluster.close();
    });

    test('single contact point constructs correct URL', () {
      final cluster = Cluster.build()
          .addContactPoint('myserver')
          .port(9999)
          .path('/ws')
          .create();
      expect(cluster.toString(), contains('myserver:9999/ws'));
      cluster.close();
    });

    test('multiple contact points produce multiple hosts', () {
      final cluster = Cluster.build().addContactPoints([
        'h1',
        'h2',
        'h3',
      ]).create();
      final str = cluster.toString();
      expect(str, contains('h1'));
      expect(str, contains('h2'));
      expect(str, contains('h3'));
      cluster.close();
    });

    test('enableSsl switches to https scheme', () {
      final cluster = Cluster.build()
          .addContactPoint('secure-host')
          .enableSsl(true)
          .create();
      expect(cluster.toString(), contains('https://secure-host'));
      cluster.close();
    });

    test('buildFrom shorthand sets single contact point', () {
      final cluster = Cluster.buildFrom('shorthand-host').create();
      expect(cluster.toString(), contains('shorthand-host'));
      cluster.close();
    });

    test('hosts list has correct count', () {
      final cluster = Cluster.build().addContactPoints([
        'a',
        'b',
        'c',
      ]).create();
      expect(cluster.hosts.length, 3);
      cluster.close();
    });

    test(
      'result iteration batch size defaults to 64 and can be overridden',
      () {
        final defaultCluster = Cluster.build().create();
        expect(defaultCluster.resultIterationBatchSize, 64);
        defaultCluster.close();

        final configuredCluster = Cluster.build()
            .resultIterationBatchSize(8)
            .create();
        expect(configuredCluster.resultIterationBatchSize, 8);
        configuredCluster.close();
      },
    );

    test('rejects a non-positive result iteration batch size', () {
      expect(
        () => Cluster.build().resultIterationBatchSize(0),
        throwsArgumentError,
      );
    });
  });

  // -------------------------------------------------------------------------
  // RoundRobin
  // -------------------------------------------------------------------------
  group('RoundRobin', () {
    test('selects from all available hosts', () {
      final hosts = [HostEntry('a'), HostEntry('b'), HostEntry('c')];
      final lb = RoundRobin();
      lb.initialize(hosts);

      final selected = {for (var i = 0; i < 9; i++) lb.select()!.url};
      expect(selected, equals({'a', 'b', 'c'}));
    });

    test('skips unavailable hosts', () {
      final hosts = [HostEntry('a'), HostEntry('b'), HostEntry('c')];
      final lb = RoundRobin();
      lb.initialize(hosts);
      lb.onUnavailable(hosts[1]);

      for (var i = 0; i < 10; i++) {
        expect(lb.select()?.url, isNot('b'));
      }
    });

    test('returns null when all hosts are unavailable', () {
      final hosts = [HostEntry('a'), HostEntry('b')];
      final lb = RoundRobin();
      lb.initialize(hosts);
      lb.onUnavailable(hosts[0]);
      lb.onUnavailable(hosts[1]);
      expect(lb.select(), isNull);
    });

    test('exclude set prevents selecting those hosts', () {
      final hosts = [HostEntry('only')];
      final lb = RoundRobin();
      lb.initialize(hosts);
      expect(lb.select(exclude: {hosts[0]}), isNull);
    });

    test('onAvailable re-adds host to rotation', () {
      final hosts = [HostEntry('a'), HostEntry('b')];
      final lb = RoundRobin();
      lb.initialize(hosts);
      lb.onUnavailable(hosts[0]);
      lb.onUnavailable(hosts[1]);
      expect(lb.select(), isNull);

      lb.onAvailable(hosts[0]);
      expect(lb.select()?.url, 'a');
    });

    test('does not add duplicate on repeated onAvailable', () {
      final hosts = [HostEntry('a')];
      final lb = RoundRobin();
      lb.initialize(hosts);
      lb.onUnavailable(hosts[0]);
      lb.onAvailable(hosts[0]);
      lb.onAvailable(hosts[0]); // second call should be idempotent

      // Should still select exactly one host per call
      int count = 0;
      for (var i = 0; i < 6; i++) {
        if (lb.select()?.url == 'a') count++;
      }
      expect(count, 6);
    });
  });

  // -------------------------------------------------------------------------
  // HostEntry
  // -------------------------------------------------------------------------
  group('HostEntry', () {
    test('creates Connection lazily and reuses it', () {
      final host = HostEntry('http://example.com');
      const opts = ConnectionOptions();
      final c1 = host.open(opts);
      final c2 = host.open(opts);
      expect(identical(c1, c2), isTrue);
      host.dispose();
    });

    test('reset closes connection and creates a fresh one on next open', () {
      final host = HostEntry('http://example.com');
      const opts = ConnectionOptions();
      final c1 = host.open(opts);
      host.reset();
      final c2 = host.open(opts);
      expect(identical(c1, c2), isFalse);
      host.dispose();
    });
  });

  // -------------------------------------------------------------------------
  // Cluster routing (uses real local HTTP servers)
  // -------------------------------------------------------------------------
  group('Cluster routing', () {
    late HttpServer goodServer;

    setUpAll(() async {
      goodServer = await HttpServer.bind('127.0.0.1', 0);
      unawaited(
        goodServer
            .forEach((req) async {
              final body = _emptyGraphBinaryResponse();
              req.response
                ..statusCode = 200
                ..headers.set(
                  'Content-Type',
                  'application/vnd.graphbinary-v4.0',
                )
                ..headers.contentLength = body.length
                ..add(body);
              await req.response.close();
            })
            .catchError((_) {}),
      );
    });

    tearDownAll(() => goodServer.close(force: true));

    test('connect() returns ClusterRemoteConnection', () {
      final cluster = Cluster.build()
          .addContactPoint('127.0.0.1')
          .port(goodServer.port)
          .path('/')
          .create();
      expect(cluster.connect(), isA<ClusterRemoteConnection>());
      cluster.close();
    });

    test('isOpen is true when at least one host is available', () {
      final cluster = Cluster.build().addContactPoints(['h1', 'h2']).create();
      expect(cluster.connect().isOpen, isTrue);
      cluster.close();
    });

    test('isOpen is false when all hosts are unavailable', () {
      final cluster = Cluster.build().addContactPoints(['h1', 'h2']).create();
      for (final h in cluster.hosts) {
        h.isAvailable = false;
      }
      expect(cluster.connect().isOpen, isFalse);
      cluster.close();
    });

    test('all hosts unavailable throws NoHostAvailableException', () async {
      final cluster = Cluster.build()
          .addContactPoints(['h1', 'h2'])
          .reconnectInterval(const Duration(hours: 1))
          .create();
      for (final h in cluster.hosts) {
        h.isAvailable = false;
      }

      final conn = cluster.connect();
      // _stream should throw immediately since no hosts are available
      await expectLater(
        conn.submit(_simpleLang('g.inject(1)')).then((t) => t.toList()),
        throwsA(isA<NoHostAvailableException>()),
      );
      await cluster.close();
    });

    test('markUnavailable schedules reconnect timer', () async {
      final cluster = Cluster.build()
          .addContactPoint('127.0.0.1')
          .port(1) // unreachable port
          .path('/')
          .reconnectInterval(const Duration(milliseconds: 50))
          .create();

      // Force the single host unavailable
      final host = cluster.hosts.first;
      host.isAvailable = false;

      // Wait briefly — no crash should occur
      await Future<void>.delayed(const Duration(milliseconds: 120));
      await cluster.close();
    });
  });

  // -------------------------------------------------------------------------
  // Failover: another host only when no request was opened
  // -------------------------------------------------------------------------
  group('Cluster failover', () {
    // Host A is 127.0.0.2 and host B is 127.0.0.1, on the same port, so one
    // ClusterBuilder port reaches both. A is always tried first.
    late HttpServer hostB;
    late int bRequests;
    ServerSocket? hostA;
    final aSockets = <Socket>[];

    setUp(() async {
      bRequests = 0;
      hostB = await HttpServer.bind('127.0.0.1', 0);
      unawaited(
        hostB
            .forEach((req) async {
              bRequests++;
              await req.drain<void>();
              final body = _validGraphBinaryResponse();
              req.response
                ..statusCode = 200
                ..headers.set(
                  'Content-Type',
                  'application/vnd.graphbinary-v4.0',
                )
                ..headers.contentLength = body.length
                ..add(body);
              await req.response.close();
            })
            .catchError((_) {}),
      );
    });

    tearDown(() async {
      for (final s in aSockets) {
        s.destroy();
      }
      aSockets.clear();
      await hostA?.close();
      hostA = null;
      await hostB.close(force: true);
    });

    /// Starts host A; [onData] gets each accepted socket and the bytes read
    /// from it so far.
    Future<void> startHostA(void Function(Socket, List<int>) onData) async {
      hostA = await ServerSocket.bind('127.0.0.2', hostB.port);
      hostA!.listen((socket) {
        aSockets.add(socket);
        final received = <int>[];
        socket.listen(
          (data) {
            received.addAll(data);
            onData(socket, received);
          },
          onError: (_) {},
          cancelOnError: true,
        );
      });
    }

    Cluster twoHosts({ConnectionOptions options = const ConnectionOptions()}) {
      final builder = Cluster.build()
          .addContactPoints(['127.0.0.2', '127.0.0.1'])
          .port(hostB.port)
          .path('/gremlin')
          .reconnectInterval(const Duration(hours: 1))
          .options(options);
      setLoadBalancingStrategy(builder, _InOrder());
      return builder.create();
    }

    Future<List<dynamic>> run(Cluster cluster) => cluster
        .connect()
        .submit(_simpleLang('g.inject(1)'))
        .then((t) => t.toList());

    test('a refused connection goes to the next host', () async {
      final cluster = twoHosts();
      expect(await run(cluster), isEmpty);
      expect(bRequests, 1);
      expect(cluster.hosts[0].isAvailable, isFalse);
      expect(cluster.hosts[1].isAvailable, isTrue);
      await cluster.close();
    });

    test('a host closing during the upload is not resent', () async {
      await startHostA((socket, received) => socket.destroy());
      // An 8 MiB body, so the socket closes while it is being written.
      final cluster = twoHosts(
        options: ConnectionOptions(
          interceptors: [
            (HttpRequest r) {
              r.body = Uint8List(8 << 20);
            },
          ],
        ),
      );
      await expectLater(run(cluster), throwsA(isA<ConnectionException>()));
      expect(bRequests, 0);
      expect(cluster.hosts[0].isAvailable, isTrue);
      await cluster.close();
    });

    test('a host closing after reading the body is not resent', () async {
      await startHostA((socket, received) {
        final text = latin1.decode(received);
        final end = text.indexOf('\r\n\r\n');
        if (end < 0) return;
        final length = int.parse(
          RegExp(
            r'content-length: *(\d+)',
            caseSensitive: false,
          ).firstMatch(text.substring(0, end))!.group(1)!,
        );
        if (received.length >= end + 4 + length) socket.destroy();
      });
      final cluster = twoHosts();
      await expectLater(run(cluster), throwsA(isA<ConnectionException>()));
      expect(bRequests, 0);
      expect(cluster.hosts[0].isAvailable, isTrue);
      await cluster.close();
    });

    test('a host stalling past readTimeout is not resent', () async {
      await startHostA((socket, received) {});
      final cluster = twoHosts(
        options: const ConnectionOptions(
          readTimeout: Duration(milliseconds: 200),
        ),
      );
      await expectLater(run(cluster), throwsA(isA<ConnectionException>()));
      expect(bRequests, 0);
      expect(cluster.hosts[0].isAvailable, isTrue);
      await cluster.close();
    });
  });

  // -------------------------------------------------------------------------
  // ClusterRemoteConnection
  // -------------------------------------------------------------------------
  group('ClusterRemoteConnection', () {
    test('tx() pins to a single host and returns Transaction', () {
      final cluster = Cluster.build()
          .addContactPoints(['h1', 'h2'])
          .options(const ConnectionOptions(traversalSource: 'gtx'))
          .create();
      final tx = cluster.connect().tx();
      expect(tx, isA<Transaction>());
      cluster.close();
    });

    test('tx() throws NoHostAvailableException when no hosts available', () {
      final cluster = Cluster.build().addContactPoint('h1').create();
      for (final h in cluster.hosts) {
        h.isAvailable = false;
      }
      expect(
        () => cluster.connect().tx(),
        throwsA(isA<NoHostAvailableException>()),
      );
      cluster.close();
    });

    test('traversalSource override is applied', () {
      final cluster = Cluster.build()
          .addContactPoint('h1')
          .options(const ConnectionOptions(traversalSource: 'g'))
          .create();
      final conn = cluster.connect('my_source');
      expect(conn.effectiveTraversalSource, 'my_source');
      cluster.close();
    });

    test('traversalSource falls back to options when not overridden', () {
      final cluster = Cluster.build()
          .addContactPoint('h1')
          .options(const ConnectionOptions(traversalSource: 'default_g'))
          .create();
      final conn = cluster.connect();
      expect(conn.effectiveTraversalSource, 'default_g');
      cluster.close();
    });
  });

  // -------------------------------------------------------------------------
  // ConnectionOptions.copyWith
  // -------------------------------------------------------------------------
  group('ConnectionOptions.copyWith', () {
    test('overrides only specified fields', () {
      const base = ConnectionOptions(traversalSource: 'g', maxConnections: 4);
      final copy = base.copyWith(traversalSource: 'gx');
      expect(copy.traversalSource, 'gx');
      expect(copy.maxConnections, 4);
    });

    test('all fields can be overridden', () {
      const base = ConnectionOptions();
      final copy = base.copyWith(
        traversalSource: 'tx',
        maxConnections: 2,
        connectTimeout: Duration(seconds: 5),
      );
      expect(copy.traversalSource, 'tx');
      expect(copy.maxConnections, 2);
      expect(copy.connectTimeout, const Duration(seconds: 5));
    });
  });

  // -------------------------------------------------------------------------
  // Cluster.close() rolls back open transactions
  // -------------------------------------------------------------------------
  group('Cluster.close() and open transactions', () {
    test(
      'rolls back a transaction left open, closing its connection',
      () async {
        final requests = <String>[];
        final server = await HttpServer.bind('127.0.0.1', 0);
        unawaited(
          server
              .forEach((req) async {
                final bytes = await req
                    .expand((chunk) => chunk)
                    .toList()
                    .then(Uint8List.fromList);
                requests.add(latin1.decode(bytes, allowInvalid: true));
                final body = _validGraphBinaryResponse();
                req.response
                  ..statusCode = 200
                  ..headers.set(
                    'Content-Type',
                    'application/vnd.graphbinary-v4.0',
                  )
                  ..headers.set('X-Transaction-Id', 'fake-tx-id')
                  ..headers.contentLength = body.length
                  ..add(body);
                await req.response.close();
              })
              .catchError((_) {}),
        );

        final cluster = Cluster.build()
            .addContactPoint('127.0.0.1')
            .port(server.port)
            .path('/')
            .create();
        final transaction = cluster.connect().tx();
        await transaction.begin();
        expect(transaction.isOpen, isTrue);

        await cluster.close();

        expect(transaction.isOpen, isFalse);
        expect(
          requests.any((r) => r.contains('tx().rollback()')),
          isTrue,
          reason: 'expected a rollback request, got: $requests',
        );
        expect(
          requests.any((r) => r.contains('tx().commit()')),
          isFalse,
          reason: 'an abandoned transaction must not be silently committed',
        );

        await server.close(force: true);
      },
    );

    test('does not touch a transaction the caller already closed', () async {
      final server = await HttpServer.bind('127.0.0.1', 0);
      unawaited(
        server
            .forEach((req) async {
              await req.drain<void>();
              final body = _validGraphBinaryResponse();
              req.response
                ..statusCode = 200
                ..headers.set(
                  'Content-Type',
                  'application/vnd.graphbinary-v4.0',
                )
                ..headers.set('X-Transaction-Id', 'fake-tx-id')
                ..headers.contentLength = body.length
                ..add(body);
              await req.response.close();
            })
            .catchError((_) {}),
      );

      final cluster = Cluster.build()
          .addContactPoint('127.0.0.1')
          .port(server.port)
          .path('/')
          .create();
      final transaction = cluster.connect().tx();
      await transaction.begin();
      await transaction.rollback();
      expect(transaction.isOpen, isFalse);

      // Must not throw trying to close an already-closed transaction again.
      await cluster.close();

      await server.close(force: true);
    });
  });
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// A minimal valid GraphBinary v4 response body encoding an empty result list.
Uint8List _emptyGraphBinaryResponse() => Uint8List.fromList([
  0x81, // version
  0x00, 0xC8, // status code 200
  0x00, 0x00, // status message: empty (length=0)
  0x00, // no exception class
  0x09, 0x00, // data type = LIST, non-null flag
  0x00, 0x00, 0x00, 0x00, // list length = 0
  0x27, 0x00, 0x00, // bulked = BOOLEAN false
]);

/// Builds a minimal [GremlinLang] that serialises to [gremlin].
GremlinLang _simpleLang(String gremlin) => GremlinLang()..addStep(gremlin);

/// A correctly-formed GraphBinary v4 response encoding an empty result list
/// with a 200 status (unlike [_emptyGraphBinaryResponse], which several
/// existing tests never actually decode).
Uint8List _validGraphBinaryResponse() {
  final b = BytesBuilder(copy: false);
  b.addByte(0x84); // version
  b.addByte(0x00); // flags: not bulked
  b.addByte(0xFD); // marker: type byte
  b.addByte(0x00); // marker: value flag
  b.addByte(0x00); // marker: content byte
  b.add(const [0, 0, 0, 200]); // status code 200, big-endian int32
  b.addByte(0x01); // null message
  b.addByte(0x01); // null exception
  return b.takeBytes();
}

/// Tries the hosts in the order they were added.
class _InOrder implements LoadBalancingStrategy {
  final _hosts = <HostEntry>[];

  @override
  void initialize(List<HostEntry> hosts) => _hosts.addAll(hosts);

  @override
  HostEntry? select({Set<HostEntry>? exclude}) {
    for (final h in _hosts) {
      if (h.isAvailable && (exclude == null || !exclude.contains(h))) return h;
    }
    return null;
  }

  @override
  void onAvailable(HostEntry host) => host.isAvailable = true;

  @override
  void onUnavailable(HostEntry host) => host.isAvailable = false;
}
