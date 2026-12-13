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
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import 'dart:io';

import 'package:test/test.dart';

import 'package:gremlin_dart/src/driver/auth.dart';
import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/client.dart';
import 'package:gremlin_dart/src/driver/cluster.dart';
import 'package:gremlin_dart/src/driver/driver_remote_connection.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';
import 'package:gremlin_dart/src/process/anonymous_traversal.dart';
import 'package:gremlin_dart/src/process/graph_traversal.dart';
import 'package:gremlin_dart/src/process/gvalue.dart';
import 'package:gremlin_dart/src/process/traversal.dart';
import 'package:gremlin_dart/src/structure/graph.dart';

// Tests in this file require a live Gremlin Server at GREMLIN_SERVER_URL
// (e.g. http://localhost:45940/gremlin). docker compose always sets it.

String? get _serverUrl => Platform.environment['GREMLIN_SERVER_URL'];

// The server's TLS port with basic authentication (user stephen, password
// password). docker compose sets it; otherwise it is the same host as
// GREMLIN_SERVER_URL on the test server's TLS port 45941.
String _basicAuthUrl(String serverUrl) =>
    Platform.environment['GREMLIN_SERVER_BASIC_AUTH_URL'] ??
    Uri.parse(serverUrl).replace(scheme: 'https', port: 45941).toString();

void main() {
  final url = _serverUrl;
  if (url == null) {
    throw StateError(
      'GREMLIN_SERVER_URL is not set; run the integration tests through '
      'docker compose (mvn verify -f tinkubator/gremlin-dart/pom.xml)',
    );
  }

  // ---------------------------------------------------------------------------
  // Connection — low-level submit
  // ---------------------------------------------------------------------------
  group('Connection', () {
    late Connection conn;

    setUp(() {
      conn = Connection(
        url,
        const ConnectionOptions(traversalSource: 'gmodern'),
      );
    });

    tearDown(() => conn.close());

    test('submit inject returns expected count', () async {
      final result = await conn.submit(
        RequestMessage.build(
          'g.inject(1,2,3)',
        ).addG('gmodern').addBulkResults(false).create(),
      );
      expect(result.items.length, 3);
    });

    test('submit V() on modern graph returns 6 vertices', () async {
      final result = await conn.submit(
        RequestMessage.build(
          'g.V()',
        ).addG('gmodern').addBulkResults(false).create(),
      );
      expect(result.items.length, 6);
    });

    test('submit with parameters resolves variable', () async {
      final client = Client(
        url,
        const ConnectionOptions(traversalSource: 'gmodern'),
      );
      addTearDown(client.close);

      final result = await client.submit(
        'g.V(x).values("name")',
        parameters: {'x': 1},
      );
      expect(result.items, ['marko']);
    });

    test('Client request times out after timeoutMillis', () async {
      final client = Client(
        url,
        const ConnectionOptions(traversalSource: 'ggrateful'),
      );
      addTearDown(client.close);

      final stopwatch = Stopwatch()..start();
      await expectLater(
        client.submit(
          'g.V().both().both().both().path().count()',
          requestOptions: const RequestOptions(timeoutMillis: 500),
        ),
        throwsA(
          isA<ResponseException>()
              .having((e) => e.statusCode, 'statusCode', 500)
              .having(
                (e) => e.serverMessage.toLowerCase(),
                'message',
                contains('timeout'),
              ),
        ),
      );
      expect(stopwatch.elapsed, lessThan(const Duration(seconds: 10)));
    });

    test('server error surfaces as ResponseException', () async {
      await expectLater(
        conn.submit(
          RequestMessage.build(
            'g.V().not_a_real_step()',
          ).addG('gmodern').create(),
        ),
        throwsA(isA<ResponseException>()),
      );
    });

    test(
      'result contains correct types after GraphBinary deserialization',
      () async {
        final result = await conn.submit(
          RequestMessage.build(
            'g.V(1).values("age")',
          ).addG('gmodern').addBulkResults(false).create(),
        );
        expect(result.items.length, 1);
        final age = result.items.first;
        // age comes back as a Dart int (GraphBinary int32 decoded)
        expect(age, isA<int>());
        expect(age, 29);
      },
    );

    test('char, Duration and offset datetime decode exactly', () async {
      final result = await conn.submit(
        RequestMessage.build(
          'g.inject(\'a\'c,\'\\u00e9\'c,Duration(5,123456789),'
          'datetime("2024-01-01T10:00:00+02:00"))',
        ).addG('gmodern').addBulkResults(false).create(),
      );
      expect(result.items, [
        const GChar(0x61),
        const GChar(0xE9),
        GDuration(5, 123456789),
        DateTime.utc(2024, 1, 1, 8),
      ]);
      expect((result.items[3] as DateTime).isUtc, isTrue);
    });

    test('a vertex with two labels is read with both', () async {
      final result = await conn.submit(
        RequestMessage.build(
          'g.V().has("name","lagoon")',
        ).addG('gzoo').addBulkResults(false).create(),
      );
      final vertex = result.items.single as Vertex;
      expect(vertex.labels, {'habitat', 'aquatic'});
    });

    test('a deflated response gives the same results as a plain one', () async {
      final plain = Connection(
        url,
        const ConnectionOptions(
          traversalSource: 'gmodern',
          compression: Compression.none,
        ),
      );
      addTearDown(plain.close);
      RequestMessage message() => RequestMessage.build(
        'g.V().order().by(id).valueMap(true)',
      ).addG('gmodern').addBulkResults(false).create();

      // conn uses the default, Compression.deflate.
      final deflated = await conn.submit(message());
      final uncompressed = await plain.submit(message());
      expect(deflated.items, hasLength(6));
      expect(deflated.items, uncompressed.items);
    });

    test('Client submits a batchSize request option', () async {
      final client = Client(
        url,
        const ConnectionOptions(traversalSource: 'gmodern'),
      );
      addTearDown(client.close);

      final result = await client.submit(
        'g.V().values("name")',
        requestOptions: const RequestOptions(batchSize: 1, bulkResults: false),
      );
      expect(result.items, hasLength(6));
    });

    test('Client overrides its traversal source per request', () async {
      final client = Client(url);
      addTearDown(client.close);

      final result = await client.submit(
        'g.V().count()',
        requestOptions: const RequestOptions(
          traversalSource: 'gmodern',
          bulkResults: false,
        ),
      );
      expect(result.items, [6]);
    });
  });

  // ---------------------------------------------------------------------------
  // DriverRemoteConnection — DSL traversal execution
  // ---------------------------------------------------------------------------
  group('DriverRemoteConnection', () {
    late DriverRemoteConnection remote;

    setUp(() {
      remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gmodern'),
      );
    });

    tearDown(() => remote.close());

    test('g.V().count() returns 6 on modern graph', () async {
      final g = traversal().with_(remote);
      final count = await g.V().count().next();
      expect(count, 6);
    });

    test('g.withComputer().V().count() returns 6 on modern graph', () async {
      final g = traversal().with_(remote);
      final count = await g.withComputer().V().count().next();
      expect(count, 6);
    });

    test('g.V().values("name") returns all vertex names', () async {
      final g = traversal().with_(remote);
      final names = await g.V().values(['name']).toList();
      expect(names.length, 6);
      expect(
        names,
        containsAll(['marko', 'vadas', 'josh', 'peter', 'lop', 'ripple']),
      );
    });

    test('g.V().has("name","marko").values("age") returns 29', () async {
      final g = traversal().with_(remote);
      final ages = await g.V().has('name', 'marko').values(['age']).toList();
      expect(ages.length, 1);
      expect(ages.first, 29);
    });

    test('g.V().hasLabel("person") returns 4 people', () async {
      final g = traversal().with_(remote);
      final people = await g.V().hasLabel('person').toList();
      expect(people.length, 4);
    });

    test('g.V().out("knows").values("name") returns knows edges', () async {
      final g = traversal().with_(remote);
      final names = await g.V().has('name', 'marko').out(['knows']).values([
        'name',
      ]).toList();
      expect(names.length, 2);
      expect(names, containsAll(['vadas', 'josh']));
    });

    test('hasNext/next over g.V() and toStream over values', () async {
      final g = traversal().with_(remote);
      final vertices = g.V();
      final seen = <Vertex>[];
      while (await vertices.hasNext()) {
        seen.add(await vertices.next<Vertex>());
      }
      expect(seen.length, 6);
      expect(await vertices.hasNext(), isFalse);
      await expectLater(vertices.next<Vertex>(), throwsStateError);

      final names = await g.V().values(['name']).toStream<String>().toList();
      expect(
        names,
        unorderedEquals(['marko', 'vadas', 'josh', 'peter', 'lop', 'ripple']),
      );
    });

    test('g.E().count() returns 6 edges on modern graph', () async {
      final g = traversal().with_(remote);
      final count = await g.E().count().next();
      expect(count, 6);
    });

    test('chained steps: select, project, by', () async {
      final g = traversal().with_(remote);
      final results = await g
          .V()
          .hasLabel('person')
          .has('name', 'marko')
          .project('name', 'age')
          .by('name')
          .by('age')
          .toList();
      expect(results.length, 1);
      final row = results.first as Map;
      expect(row['name'], 'marko');
      expect(row['age'], 29);
    });

    test('g.V(GValue("x", 1)).values("name") returns marko', () async {
      final g = traversal().with_(remote);
      final names = await g.V(GValue('x', 1)).values('name').toList();
      expect(names, ['marko']);
    });

    test('a GValue in a child traversal and a predicate is sent', () async {
      final g = traversal().with_(remote);
      final names = await g
          .V()
          .where(Anon.has('age', P.gt(GValue('minAge', 30))))
          .has('name', TextP.startingWith(GValue('prefix', 'p')))
          .values('name')
          .toList();
      expect(names, ['peter']);
    });

    test('g.inject() with varargs returns elements', () async {
      final g = traversal().with_(remote);
      final results = await g.inject(1, 2, 3).toList();
      expect(results.length, 3);
    });

    test('toList on empty traversal returns empty list', () async {
      final g = traversal().with_(remote);
      final results = await g.V().has('name', 'nobody').toList();
      expect(results, isEmpty);
    });
  });

  // ---------------------------------------------------------------------------
  // with_() options sent as request fields
  // ---------------------------------------------------------------------------
  group('with_ options', () {
    late DriverRemoteConnection remote;
    late GraphTraversalSource g;

    setUp(() {
      remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gmodern'),
      );
      g = traversal().with_(remote);
    });

    tearDown(() => remote.close());

    test('timeoutMillis times the traversal out', () async {
      final grateful = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'ggrateful'),
      );
      addTearDown(grateful.close);

      final stopwatch = Stopwatch()..start();
      await expectLater(
        traversal()
            .with_(grateful)
            .with_('timeoutMillis', 500)
            .V()
            .both()
            .both()
            .both()
            .path()
            .count()
            .next(),
        throwsA(
          isA<ResponseException>()
              .having((e) => e.statusCode, 'statusCode', 500)
              .having(
                (e) => e.serverMessage.toLowerCase(),
                'message',
                contains('timeout'),
              ),
        ),
      );
      expect(stopwatch.elapsed, lessThan(const Duration(seconds: 10)));
    });

    test('batchSize 1 still returns every vertex', () async {
      // bulkResults false: with bulking, gremlin-server counts each traverser
      // as two entries of a batch, so it never completes a batch of an odd
      // size (HttpGremlinEndpointHandler.handleIterator) and the request
      // times out.
      expect(
        await g.with_('bulkResults', false).with_('batchSize', 1).V().toList(),
        hasLength(6),
      );
    });

    test(
      'materializeProperties chooses whether properties come back',
      () async {
        final tokens = await g
            .with_('materializeProperties', 'tokens')
            .V()
            .toList();
        expect(tokens, hasLength(6));
        expect(tokens.cast<Vertex>().every((v) => v.properties.isEmpty), true);
        final all = await g.with_('materializeProperties', 'all').V().toList();
        expect(all.cast<Vertex>().every((v) => v.properties.isNotEmpty), true);
      },
    );

    test('bulkResults false returns every result', () async {
      expect(
        await g.with_('bulkResults', false).V().both().toList(),
        hasLength(12),
      );
    });

    test('language selects the script engine', () async {
      expect(await g.with_('language', 'gremlin-groovy').V().count().toList(), [
        6,
      ]);
      await expectLater(
        g.with_('language', 'gremlin-nope').V().count().toList(),
        throwsA(
          isA<ResponseException>().having(
            (e) => e.statusCode,
            'statusCode',
            400,
          ),
        ),
      );
    });

    test('an unknown key is not sent', () async {
      expect(await g.with_('providerKey', 1).V().count().next(), 6);
    });
  });

  // ---------------------------------------------------------------------------
  // Cluster — load balancing and connection pooling
  // ---------------------------------------------------------------------------
  group('Cluster', () {
    test('single host connect and query', () async {
      final cluster = Cluster.build()
          .addContactPoint(Uri.parse(url).host)
          .port(Uri.parse(url).port)
          .path(Uri.parse(url).path)
          .create();
      try {
        final conn = cluster.connect('gmodern');
        final g = traversal().with_(conn);
        final count = await g.V().count().next();
        expect(count, 6);
      } finally {
        await cluster.close();
      }
    });

    test('cluster survives multiple sequential queries', () async {
      final cluster = Cluster.build()
          .addContactPoint(Uri.parse(url).host)
          .port(Uri.parse(url).port)
          .path(Uri.parse(url).path)
          .create();
      try {
        final conn = cluster.connect('gmodern');
        final g = traversal().with_(conn);
        for (var i = 0; i < 5; i++) {
          final count = await g.V().count().next();
          expect(count, 6);
        }
      } finally {
        await cluster.close();
      }
    });

    test(
      'cluster default batch size is applied to traversal requests',
      () async {
        final cluster = Cluster.build()
            .addContactPoint(Uri.parse(url).host)
            .port(Uri.parse(url).port)
            .path(Uri.parse(url).path)
            .resultIterationBatchSize(2)
            .create();
        try {
          final g = traversal().with_(cluster.connect('gmodern'));
          final names = await g.V().values('name').toList();
          expect(names, hasLength(6));
        } finally {
          await cluster.close();
        }
      },
    );
  });

  // ---------------------------------------------------------------------------
  // Transaction (session-based)
  // ---------------------------------------------------------------------------
  group('Transaction', () {
    test('writes in a tx are visible after commit', () async {
      final remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gtx'),
      );
      try {
        final g = traversal().with_(remote);
        final name = 'alice-${DateTime.now().microsecondsSinceEpoch}';
        final startCount = await g.V().has('name', name).count().next<int>();

        final tx = remote.tx();
        final gtx = await tx.begin();
        await gtx.addV('person').property('name', name).iterate();
        await tx.commit();

        final count = await g.V().has('name', name).count().next();
        expect(count, startCount + 1);

        // cleanup
        await g.V().has('name', name).drop().iterate();
      } finally {
        await remote.close();
      }
    });

    test('rollback discards writes', () async {
      final remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gtx'),
      );
      try {
        final g = traversal().with_(remote);
        final name = 'bob-${DateTime.now().microsecondsSinceEpoch}';
        final startCount = await g.V().has('name', name).count().next<int>();

        final tx = remote.tx();
        final gtx = await tx.begin();
        await gtx.addV('person').property('name', name).iterate();
        await tx.rollback();

        final count = await g.V().has('name', name).count().next();
        expect(count, startCount);
      } finally {
        await remote.close();
      }
    });

    test('close rolls back an open transaction', () async {
      final remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gtx'),
      );
      try {
        final g = traversal().with_(remote);
        final name = 'carol-${DateTime.now().microsecondsSinceEpoch}';

        final tx = remote.tx();
        final gtx = await tx.begin();
        await gtx.addV('person').property('name', name).iterate();
        await tx.close();

        expect(tx.isOpen, isFalse);
        expect(await g.V().has('name', name).count().next(), 0);
      } finally {
        await remote.close();
      }
    });

    test('a second begin joins the open transaction', () async {
      final remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gtx'),
      );
      try {
        final g = traversal().with_(remote);
        final name = 'dave-${DateTime.now().microsecondsSinceEpoch}';

        final tx = remote.tx();
        final first = await tx.begin();
        await first.addV('person').property('name', name).iterate();
        final second = await tx.begin();
        expect(tx.isOpen, isTrue);
        expect(await second.V().has('name', name).count().next(), 1);
        expect(await g.V().has('name', name).count().next(), 0);
        await tx.commit();

        expect(await g.V().has('name', name).count().next(), 1);
        await g.V().has('name', name).drop().iterate();
      } finally {
        await remote.close();
      }
    });

    test('executeInTx commits the writes of its work', () async {
      final remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gtx'),
      );
      try {
        final g = traversal().with_(remote);
        final name = 'erin-${DateTime.now().microsecondsSinceEpoch}';

        final added = await g.executeInTx((gtx) async {
          await gtx.addV('person').property('name', name).iterate();
          await gtx.addV('person').property('name', name).iterate();
          return gtx.V().has('name', name).count().next<int>();
        });

        expect(added, 2);
        expect(await g.V().has('name', name).count().next(), 2);
        await g.V().has('name', name).drop().iterate();
      } finally {
        await remote.close();
      }
    });

    test('a closed transaction cannot begin again', () async {
      final remote = DriverRemoteConnection(
        url,
        const ConnectionOptions(traversalSource: 'gtx'),
      );
      try {
        final tx = remote.tx();
        await tx.begin();
        await tx.commit();

        await expectLater(
          tx.begin(),
          throwsA(
            isA<StateError>().having(
              (e) => e.message,
              'message',
              'Transaction is closed and cannot be reused; begin a new transaction',
            ),
          ),
        );
        await tx.close();
        expect(tx.isOpen, isFalse);
      } finally {
        await remote.close();
      }
    });
  });

  // ---------------------------------------------------------------------------
  // Basic authentication
  // ---------------------------------------------------------------------------
  group('Auth.basic', () {
    final authUrl = _basicAuthUrl(url);

    ConnectionOptions withAuth(String password) => ConnectionOptions(
      traversalSource: 'gmodern',
      auth: Auth.basic('stephen', password),
      ssl: const SslOptions(skipCertificateVerification: true),
    );

    test('the right password is accepted', () async {
      final remote = DriverRemoteConnection(authUrl, withAuth('password'));
      try {
        final count = await traversal().with_(remote).V().count().next();
        expect(count, 6);
      } finally {
        await remote.close();
      }
    });

    test('a wrong password is a 401 ResponseException', () async {
      final remote = DriverRemoteConnection(authUrl, withAuth('wrong'));
      try {
        await expectLater(
          traversal().with_(remote).V().count().next(),
          throwsA(
            isA<ResponseException>().having(
              (e) => e.statusCode,
              'statusCode',
              401,
            ),
          ),
        );
      } finally {
        await remote.close();
      }
    });
  });
}
