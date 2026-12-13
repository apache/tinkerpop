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

import 'dart:convert';
import 'dart:typed_data';

import 'package:gremlin_dart/driver/client.dart';
import 'package:gremlin_dart/driver/remote_connection.dart';
import 'package:gremlin_dart/process/anonymous_traversal.dart';
import 'package:gremlin_dart/process/graph_traversal.dart';
import 'package:gremlin_dart/process/gremlin_lang.dart';
import 'package:gremlin_dart/process/traversal.dart';
import 'package:gremlin_dart/process/traversal_strategy.dart';
import 'package:gremlin_dart/structure/io/graph_binary/graph_binary_writer.dart';
import 'package:test/test.dart';

/// Counts the traversals submitted to it and returns no results.
class _CountingConnection extends RemoteConnection {
  final submitted = <GremlinLang>[];

  _CountingConnection() : super('http://localhost/gremlin');

  @override
  Future<RemoteTraversal> submit(GremlinLang gremlinLang) async {
    submitted.add(gremlinLang);
    return RemoteTraversal(const Stream<dynamic>.empty());
  }

  @override
  Future<void> open() async {}

  @override
  bool get isOpen => true;

  @override
  Future<void> commit() async {}

  @override
  Future<void> rollback() async {}

  @override
  Future<void> close() async {}
}

/// A provider strategy: its configuration reaches the server in the gremlin
/// text.
class ProviderStrategy extends TraversalStrategy {
  ProviderStrategy()
    : super(strategyName: 'ProviderStrategy', configuration: {'k': 1});
}

/// The request bytes the driver sends for [gremlinLang].
Uint8List _requestBytes(GremlinLang gremlinLang) =>
    GraphBinaryWriter().writeRequest(
      buildRequestMessage(
        gremlinLang.getGremlin(),
        'g',
        requestOptions: RequestOptions.fromGremlinLang(gremlinLang),
      ),
    );

/// The bytes of the request field [key] with [value].
List<int> _field(String key, dynamic value) {
  final writer = GraphBinaryWriter();
  return [...writer.encodeValue(key), ...writer.encodeValue(value)];
}

bool _contains(List<int> bytes, List<int> part) {
  for (var i = 0; i + part.length <= bytes.length; i++) {
    var match = true;
    for (var j = 0; j < part.length; j++) {
      if (bytes[i + j] != part[j]) {
        match = false;
        break;
      }
    }
    if (match) return true;
  }
  return false;
}

void main() {
  late _CountingConnection connection;
  late GraphTraversalSource g;

  setUp(() {
    connection = _CountingConnection();
    g = traversal().with_(connection);
  });

  group('request fields', () {
    test('batchSize is sent as an Int field', () {
      final gl = g.with_('batchSize', 1).V().gremlinLang;
      expect(_contains(_requestBytes(gl), _field('batchSize', GInt(1))), true);
    });

    test('bulkResults false is sent, and true is the default', () {
      final off = g.with_('bulkResults', false).V().both().gremlinLang;
      expect(_contains(_requestBytes(off), _field('bulkResults', false)), true);
      expect(
        RequestOptions.fromGremlinLang(g.V().gremlinLang).bulkResults,
        true,
      );
    });

    test('timeoutMillis, materializeProperties and language are sent', () {
      final gl = g
          .with_('timeoutMillis', GLong(500))
          .with_('materializeProperties', 'tokens')
          .with_('language', 'gremlin-groovy')
          .V()
          .gremlinLang;
      final options = RequestOptions.fromGremlinLang(gl);
      expect(options.timeoutMillis, 500);
      expect(options.materializeProperties, 'tokens');
      expect(options.language, 'gremlin-groovy');
      final bytes = _requestBytes(gl);
      expect(_contains(bytes, _field('timeoutMillis', 500)), true);
      expect(_contains(bytes, _field('materializeProperties', 'tokens')), true);
      expect(_contains(bytes, _field('language', 'gremlin-groovy')), true);
    });

    test('a later value for the same key wins', () {
      final gl = g.with_('batchSize', 1).with_('batchSize', 2).V().gremlinLang;
      expect(RequestOptions.fromGremlinLang(gl).batchSize, 2);
      expect(_contains(_requestBytes(gl), _field('batchSize', GInt(2))), true);
    });

    test('a later OptionsStrategy wins over an earlier one', () {
      final gl = g
          .withStrategies(OptionsStrategy({'batchSize': 1}))
          .withStrategies(OptionsStrategy({'batchSize': 3}))
          .V()
          .gremlinLang;
      expect(RequestOptions.fromGremlinLang(gl).batchSize, 3);
    });
  });

  group('rejected values', () {
    final cases = <String, List<dynamic>>{
      // key: [wrong type, out of range]
      'timeoutMillis': ['500', -1],
      'batchSize': ['1', 0],
      'materializeProperties': [1, 'some'],
      'bulkResults': ['false', null],
      'language': [1, ''],
    };
    for (final MapEntry(key: key, value: values) in cases.entries) {
      for (final value in values) {
        test('with_($key, $value) throws before a request is sent', () async {
          await expectLater(
            () => g.with_(key, value).V().toList(),
            throwsA(isA<ArgumentError>().having((e) => e.name, 'name', key)),
          );
          await expectLater(
            () => g.withStrategies(OptionsStrategy({key: value})).V().toList(),
            throwsArgumentError,
          );
          expect(connection.submitted, isEmpty);
        });
      }
    }

    test('batchSize above 2^31-1 is rejected', () {
      expect(() => g.with_('batchSize', 2147483648), throwsArgumentError);
      expect(g.with_('batchSize', 2147483647), isNotNull);
    });

    test('the message names the accepted values', () {
      expect(
        () => g.with_('materializeProperties', 'some'),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            contains("'tokens' or 'all'"),
          ),
        ),
      );
    });
  });

  group('unknown keys', () {
    for (final (key, value) in [('providerKey', 1), ('evaluationTimeout', 5)]) {
      test('$key is neither sent nor rendered', () async {
        final gl = g.with_(key, value).V().gremlinLang;
        expect(gl.getGremlin(), g.V().gremlinLang.getGremlin());
        final text = latin1.decode(_requestBytes(gl));
        expect(text, isNot(contains(key)));
        await g.with_(key, value).V().toList();
        expect(connection.submitted, hasLength(1));
      });
    }
  });

  group('multilabel and singlelabel', () {
    test('with_ renders them into the gremlin text', () {
      expect(
        g.with_('multilabel').V().gremlinLang.getGremlin(),
        'g.with("multilabel").V()',
      );
      expect(
        g.with_('singlelabel').V().gremlinLang.getGremlin(),
        'g.with("singlelabel").V()',
      );
    });

    test('each is rendered once, by the call that adds it', () {
      expect(
        g
            .with_('multilabel')
            .with_('batchSize', 1)
            .with_('singlelabel')
            .with_('timeoutMillis', 5)
            .V()
            .gremlinLang
            .getGremlin(),
        'g.with("multilabel").with("singlelabel").V()',
      );
    });

    test('withStrategies renders them for an OptionsStrategy', () {
      expect(
        g
            .withStrategies(OptionsStrategy({'multilabel': true}))
            .with_('batchSize', 1)
            .V()
            .gremlinLang
            .getGremlin(),
        'g.with("multilabel").V()',
      );
    });

    test('they are not sent as request fields', () {
      final bytes = _requestBytes(g.with_('multilabel').V().gremlinLang);
      expect(_contains(bytes, _field('multilabel', true)), false);
    });
  });

  test('a provider strategy carries its configuration in the text', () {
    expect(
      g.withStrategies(ProviderStrategy()).V().gremlinLang.getGremlin(),
      'g.withStrategies(new ProviderStrategy(k:1)).V()',
    );
  });
}
