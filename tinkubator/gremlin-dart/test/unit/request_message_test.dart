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

import 'dart:typed_data';

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_reader.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_writer.dart';
import 'package:test/test.dart';

// The fields map and the gremlin of a GraphBinary request, read back with the
// response reader: the map is written without its type code, so the code of a
// Map (0x0A) and a value flag are put in front of it.
Future<(Map<dynamic, dynamic>, String)> _readRequest(Uint8List bytes) async {
  expect(bytes.first, 0x84);
  final reader = GraphBinaryReader();
  final fields = await reader.decodeValue(
    Uint8List.fromList([0x0A, 0x00, ...bytes.sublist(1)]),
  );
  final mapLength = _mapLength(fields as Map);
  final gremlin = await reader.decodeValue(
    Uint8List.fromList([0x03, 0x00, ...bytes.sublist(1 + mapLength)]),
  );
  return (fields, gremlin as String);
}

int _mapLength(Map<dynamic, dynamic> fields) =>
    GraphBinaryWriter().encodeValue(fields).length - 2;

void main() {
  group('RequestMessage tests every option and the parameters field', () {
    test('a request with no options has the gremlin and gremlin-lang', () {
      final m = RequestMessage.build('g.V()').create();
      expect(m.gremlin, 'g.V()');
      expect(m.language, 'gremlin-lang');
      expect(m.parameters, isNull);
      expect(m.g, isNull);
      expect(m.transactionId, isNull);
      expect(m.materializeProperties, isNull);
      expect(m.timeoutMillis, isNull);
      expect(m.bulkResults, isNull);
      expect(m.batchSize, isNull);
      expect(m.fields, isEmpty);
      expect(m.toJson(), {'gremlin': 'g.V()', 'language': 'gremlin-lang'});
    });

    test('each option sets its field', () {
      final m = RequestMessage.build('g.V()')
          .addLanguage('gremlin-groovy')
          .addG('gmodern')
          .addTransactionId('tx-1')
          .addMaterializeProperties('tokens')
          .addTimeoutMillis(1500)
          .addBulkResults(false)
          .addBatchSize(32)
          .addField('custom', 'v')
          .create();
      expect(m.language, 'gremlin-groovy');
      expect(m.g, 'gmodern');
      expect(m.transactionId, 'tx-1');
      expect(m.materializeProperties, 'tokens');
      expect(m.timeoutMillis, 1500);
      expect(m.bulkResults, false);
      expect(m.batchSize, 32);
      expect(m.fields, {'custom': 'v'});
      expect(m.toJson(), {
        'gremlin': 'g.V()',
        'language': 'gremlin-groovy',
        'g': 'gmodern',
        'transactionId': 'tx-1',
        'materializeProperties': 'tokens',
        'timeoutMillis': 1500,
        'bulkResults': false,
        'batchSize': 32,
        'custom': 'v',
      });
    });

    test('materializeProperties takes tokens or all only', () {
      expect(
        RequestMessage.build(
          'g.V()',
        ).addMaterializeProperties('all').create().materializeProperties,
        'all',
      );
      expect(
        () => RequestMessage.build('g.V()').addMaterializeProperties('some'),
        throwsArgumentError,
      );
    });

    test('a negative timeout and an empty transaction id are rejected', () {
      expect(
        () => RequestMessage.build('g.V()').addTimeoutMillis(-1),
        throwsArgumentError,
      );
      expect(
        RequestMessage.build(
          'g.V()',
        ).addTimeoutMillis(0).create().timeoutMillis,
        0,
      );
      expect(
        () => RequestMessage.build('g.V()').addTransactionId(''),
        throwsArgumentError,
      );
    });

    test('a later call of an option replaces the earlier value', () {
      final m = RequestMessage.build(
        'g.V()',
      ).addBatchSize(1).addBatchSize(2).addG('a').addG('b').create();
      expect(m.batchSize, 2);
      expect(m.g, 'b');
    });

    test('the fields cannot be modified after create', () {
      final m = RequestMessage.build('g.V()').addField('a', 1).create();
      expect(() => m.fields['b'] = 2, throwsUnsupportedError);
    });

    group('the parameters field', () {
      test('holds the parameters as a gremlin-lang map literal', () {
        final m = RequestMessage.build('g.V(x).has(k,y)')
            .addParameter('x', 1)
            .addParameters({'k': 'name', 'y': GLong(2)})
            .create();
        expect(m.parameters, "['x':1,'k':'name','y':2L]");
        expect(m.toJson()['parameters'], "['x':1,'k':'name','y':2L]");
      });

      test('renders each value type as a literal', () {
        final m = RequestMessage.build('g.V()').addParameters({
          'n': null,
          'b': true,
          'd': 1.5,
          'l': [1, 'a'],
          'm': {'a': 1},
          'p': P.gt(1),
          't': T.id,
        }).create();
        expect(
          m.parameters,
          "['n':null,'b':true,'d':1.5D,'l':[1,'a'],'m':['a':1],'p':gt(1),'t':T.id]",
        );
      });

      test('a later value for a name replaces the earlier one', () {
        final m = RequestMessage.build(
          'g.V(x)',
        ).addParameter('x', 1).addParameters({'x': 2}).create();
        expect(m.parameters, "['x':2]");
      });

      test('is absent when no parameter is added', () {
        final m = RequestMessage.build('g.V()').addParameters({}).create();
        expect(m.parameters, isNull);
        expect(m.toJson().containsKey('parameters'), isFalse);
      });

      test('a value GremlinLang cannot write fails at create', () {
        expect(
          () => RequestMessage.build(
            'g.V(x)',
          ).addParameter('x', Object()).create(),
          throwsArgumentError,
        );
      });
    });

    test(
      'the GraphBinary request carries every field and the gremlin',
      () async {
        final m = RequestMessage.build('g.V(x)')
            .addG('g')
            .addTransactionId('tx-1')
            .addMaterializeProperties('all')
            .addTimeoutMillis(1500)
            .addBulkResults(true)
            .addBatchSize(32)
            .addParameter('x', 1)
            .addField('custom', 'v')
            .create();
        final (fields, gremlin) = await _readRequest(
          GraphBinaryWriter().writeRequest(m),
        );
        expect(gremlin, 'g.V(x)');
        expect(fields, {
          'language': 'gremlin-lang',
          'g': 'g',
          'transactionId': 'tx-1',
          'parameters': "['x':1]",
          'timeoutMillis': 1500,
          'materializeProperties': 'all',
          'bulkResults': true,
          'batchSize': 32,
          'custom': 'v',
        });
      },
    );
  });
}
