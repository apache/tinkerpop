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

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';

// Each token enum's values, in declaration order, with the Java name each
// renders as.
final _tokens = <String, (List<GremlinEnum>, List<String>)>{
  'Barrier': (Barrier.values, ['Barrier.normSack']),
  'Cardinality': (
    Cardinality.values,
    ['Cardinality.list', 'Cardinality.set', 'Cardinality.single'],
  ),
  'Column': (Column.values, ['Column.keys', 'Column.values']),
  'Direction': (
    Direction.values,
    ['Direction.OUT', 'Direction.IN', 'Direction.BOTH'],
  ),
  'DT': (DT.values, ['DT.second', 'DT.minute', 'DT.hour', 'DT.day']),
  'GType': (
    GType.values,
    [
      for (final name in [
        'BIGDECIMAL',
        'BIGINT',
        'BINARY',
        'BOOLEAN',
        'BYTE',
        'CHAR',
        'DATETIME',
        'DOUBLE',
        'DURATION',
        'EDGE',
        'FLOAT',
        'GRAPH',
        'INT',
        'LIST',
        'LONG',
        'MAP',
        'NULL',
        'NUMBER',
        'PATH',
        'PROPERTY',
        'SET',
        'SHORT',
        'STRING',
        'TREE',
        'UUID',
        'VERTEX',
        'VPROPERTY',
      ])
        'GType.$name',
    ],
  ),
  'Merge': (
    Merge.values,
    ['Merge.onCreate', 'Merge.onMatch', 'Merge.outV', 'Merge.inV'],
  ),
  'Operator': (
    Operator.values,
    [
      for (final name in [
        'addAll',
        'and',
        'assign',
        'div',
        'max',
        'min',
        'minus',
        'mult',
        'or',
        'sum',
        'sumLong',
      ])
        'Operator.$name',
    ],
  ),
  'Order': (Order.values, ['Order.asc', 'Order.desc', 'Order.shuffle']),
  'Pick': (Pick.values, ['Pick.any', 'Pick.none', 'Pick.unproductive']),
  'Pop': (Pop.values, ['Pop.all', 'Pop.first', 'Pop.last', 'Pop.mixed']),
  'Scope': (Scope.values, ['Scope.global', 'Scope.local']),
  'T': (T.values, ['T.id', 'T.key', 'T.label', 'T.value']),
};

// Each predicate family's factories, with an equal copy built separately, a
// predicate that differs in its operand only, and the rendering of the first.
final _predicates = <String, List<(P, P, P, String)>>{
  'P comparison': [
    (P.eq(1), P.eq(1), P.eq(2), 'eq(1)'),
    (P.neq(1), P.neq(1), P.neq(2), 'neq(1)'),
    (P.gt(1), P.gt(1), P.gt(1.0), 'gt(1)'),
    (P.gte(1), P.gte(1), P.gte(2), 'gte(1)'),
    (P.lt(GLong(1)), P.lt(GLong(1)), P.lt(1), 'lt(1L)'),
    (P.lte('a'), P.lte('a'), P.lte('b'), "lte('a')"),
  ],
  'P range': [
    (P.between(1, 5), P.between(1, 5), P.between(1, 6), 'between(1,5)'),
    (P.inside(1, 5), P.inside(1, 5), P.inside(0, 5), 'inside(1,5)'),
    (P.outside(1, 5), P.outside(1, 5), P.outside(1, 4), 'outside(1,5)'),
  ],
  'P collection': [
    (P.within(1, 2), P.within([1, 2]), P.within(1, 3), 'within([1,2])'),
    (
      P.without(['a', 'b']),
      P.without('a', 'b'),
      P.without('a'),
      "without(['a','b'])",
    ),
    (P.within(), P.within([]), P.within(1), 'within([])'),
  ],
  'P not and typeOf': [
    (P.not(P.eq(1)), P.not(P.eq(1)), P.not(P.eq(2)), 'not(eq(1))'),
    (
      P.typeOf(GType.int),
      P.typeOf(GType.int),
      P.typeOf(GType.long),
      'typeOf(GType.INT)',
    ),
  ],
  'P connectives': [
    (
      P.gt(1).and(P.lt(5)),
      P.gt(1).and(P.lt(5)),
      P.gt(1).or(P.lt(5)),
      'gt(1).and(lt(5))',
    ),
    (
      P.eq(1).or(P.eq(2)),
      P.eq(1).or(P.eq(2)),
      P.eq(1).or(P.eq(3)),
      'eq(1).or(eq(2))',
    ),
  ],
  'TextP': [
    (
      TextP.containing('a'),
      TextP.containing('a'),
      TextP.containing('b'),
      "containing('a')",
    ),
    (
      TextP.notContaining('a'),
      TextP.notContaining('a'),
      TextP.notContaining('b'),
      "notContaining('a')",
    ),
    (
      TextP.startingWith('a'),
      TextP.startingWith('a'),
      TextP.startingWith('b'),
      "startingWith('a')",
    ),
    (
      TextP.notStartingWith('a'),
      TextP.notStartingWith('a'),
      TextP.notStartingWith('b'),
      "notStartingWith('a')",
    ),
    (
      TextP.endingWith('a'),
      TextP.endingWith('a'),
      TextP.endingWith('b'),
      "endingWith('a')",
    ),
    (
      TextP.notEndingWith('a'),
      TextP.notEndingWith('a'),
      TextP.notEndingWith('b'),
      "notEndingWith('a')",
    ),
    (TextP.regex('^a'), TextP.regex('^a'), TextP.regex('^b'), "regex('^a')"),
    (
      TextP.notRegex('^a'),
      TextP.notRegex('^a'),
      TextP.notRegex('^b'),
      "notRegex('^a')",
    ),
  ],
};

String _render(dynamic value) =>
    (GremlinLang()..addStep('inject', [value])).getGremlin();

void main() {
  group(
    'every token enum has an equality and a GremlinLang rendering test',
    () {
      for (final MapEntry(key: name, value: (values, rendered))
          in _tokens.entries) {
        group(name, () {
          test('each value equals only itself', () {
            for (var i = 0; i < values.length; i++) {
              for (var j = 0; j < values.length; j++) {
                expect(values[i] == values[j], i == j);
                if (i == j) {
                  expect(values[i].hashCode, values[j].hashCode);
                }
              }
            }
          });

          test('each value renders as its Java name', () {
            expect(values.map(GremlinLang.valueToGremlinLiteral), rendered);
            expect(_render(values.first), 'g.inject(${rendered.first})');
            expect(values.map((v) => '$v'), rendered);
          });
        });
      }

      test('Direction.from and Direction.to are OUT and IN', () {
        expect(Direction.from, same(Direction.out));
        expect(Direction.to, same(Direction.in_));
        expect(_render(Direction.from), 'g.inject(Direction.OUT)');
        expect(_render(Direction.to), 'g.inject(Direction.IN)');
      });

      test('a Cardinality value renders with its cardinality', () {
        expect(
          (GremlinLang()..addStep('property', [Cardinality.list('a'), 1]))
              .getGremlin(),
          "g.property(Cardinality.list('a'),1)",
        );
      });
    },
  );

  group(
    'every predicate family has an equality and a GremlinLang rendering test',
    () {
      for (final MapEntry(key: family, value: cases) in _predicates.entries) {
        group(family, () {
          for (final (p, equal, different, rendered) in cases) {
            test(rendered, () {
              expect(p, equal);
              expect(p.hashCode, equal.hashCode);
              expect(p, isNot(different));
              expect(_render(p), 'g.inject($rendered)');
            });
          }
        });
      }

      test('a TextP is never equal to a P with the same operator', () {
        expect(TextP('eq', 'a'), isNot(P('eq', 'a')));
        expect(P('eq', 'a'), isNot(TextP('eq', 'a')));
      });

      test('an explicit null operand is kept apart from no operand', () {
        expect(P('between', 1, null), isNot(P('between', 1)));
        expect(_render(P('between', 1, null)), 'g.inject(between(1,null))');
      });

      test('a TextP takes an anonymous traversal operand', () {
        expect(
          _render(TextP.containing(Anon.constant('a'))),
          "g.inject(containing(__.constant('a')))",
        );
      });

      test('a TextP rejects an operand that is not a String', () {
        expect(() => TextP.regex(Anon.constant('a')), throwsArgumentError);
        expect(() => TextP.containing(1), throwsArgumentError);
      });
    },
  );

  test('each removed token name is an analyzer error', () async {
    const fixture = 'test/fixtures/removed_api_tokens.dart';
    final lines = File(fixture).readAsLinesSync();
    final expected = <int>[
      for (var i = 0; i < lines.length; i++)
        if (lines[i].endsWith('// removed')) i + 1,
    ];
    expect(expected, hasLength(17));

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
