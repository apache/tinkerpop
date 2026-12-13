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

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:gremlin_dart/src/driver/client.dart' show buildRequestMessage;
import 'package:test/test.dart';

final _g = GraphTraversalSource(Graph(), TraversalStrategies());

/// Adds has('a', GValue('x', first)) and then has('b', GValue('x', second)).
GraphTraversal _twice(dynamic first, dynamic second) =>
    _g.V().has('a', GValue('x', first)).has('b', GValue('x', second));

void main() {
  group('GValue', () {
    test('renders as its name and records its value', () {
      final t = _g.V(GValue('x', 1)).values('name');
      expect(t.gremlinLang.getGremlin(), 'g.V(x).values(\'name\')');
      expect(t.gremlinLang.parameters, {'x': 1});
    });

    test('cannot hold another GValue', () {
      expect(() => GValue('x', GValue('y', 1)), throwsArgumentError);
    });

    test('a value that cannot be rendered throws when the step is added', () {
      final t = _g.V();
      expect(() => t.has('a', GValue('x', Object())), throwsArgumentError);
      expect(
        () => t.has('a', GValue('x', [GValue('y', 1)])),
        throwsArgumentError,
      );
      expect(t.gremlinLang.getGremlin(), 'g.V()');
      expect(t.gremlinLang.parameters, isEmpty);
    });

    test('an invalid name throws', () {
      for (final name in ['', '1x', 'a-b', 'a b', 'a.b']) {
        expect(
          () => _g.V().has('a', GValue(name, 1)),
          throwsArgumentError,
          reason: name,
        );
      }
      for (final name in ['x', '_x', r'$x', 'x1', 'été', 'x_1\$']) {
        expect(_g.V().has('a', GValue(name, 1)).gremlinLang.parameters, {
          name: 1,
        }, reason: name);
      }
    });

    test('parameters cannot be modified', () {
      final parameters = _g.V(GValue('x', 1)).gremlinLang.parameters;
      expect(() => parameters['y'] = 2, throwsUnsupportedError);
    });
  });

  group('duplicate names', () {
    test('the same scalar is accepted', () {
      expect(_twice(1, 1).gremlinLang.parameters, {'x': 1});
      expect(_twice('a', 'a').gremlinLang.parameters, {'x': 'a'});
    });

    test('a different scalar throws', () {
      expect(() => _twice(1, 2), throwsArgumentError);
    });

    test('1 and 1.0 differ', () {
      expect(() => _twice(1, 1.0), throwsArgumentError);
    });

    test('equal nested lists built separately are accepted', () {
      final t = _twice(
        [
          1,
          [2, 3],
        ],
        [
          1,
          [2, 3],
        ],
      );
      expect(t.gremlinLang.parameters, {
        'x': [
          1,
          [2, 3],
        ],
      });
    });

    test('a nested difference throws', () {
      expect(
        () => _twice(
          [
            1,
            [2, 3],
          ],
          [
            1,
            [2, 4],
          ],
        ),
        throwsArgumentError,
      );
    });

    test('map keys 1 and 1.0 differ', () {
      expect(() => _twice({1: 'x'}, {1.0: 'x'}), throwsArgumentError);
    });

    test('set elements 1 and 1.0 differ', () {
      expect(() => _twice({1}, {1.0}), throwsArgumentError);
    });

    test('equal maps holding lists and sets are accepted', () {
      _twice(
        {
          'a': [
            1,
            {2},
          ],
        },
        {
          'a': [
            1,
            {2},
          ],
        },
      );
    });

    test('sets of lists are matched one to one', () {
      _twice(
        {
          [1],
          [2],
        },
        {
          [2],
          [1],
        },
      );
      expect(
        () => _twice(
          {
            [1],
            [2],
          },
          {
            [1],
            [3],
          },
        ),
        throwsArgumentError,
      );
    });

    test('value wrappers compare by class and value', () {
      _twice(GInt(1), GInt(1));
      _twice(GDecimal(2, BigInt.from(5)), GDecimal(2, BigInt.from(5)));
      expect(() => _twice(GInt(1), GLong(1)), throwsArgumentError);
      expect(() => _twice(GInt(1), 1), throwsArgumentError);
      expect(
        () =>
            _twice(GDecimal(1, BigInt.from(10)), GDecimal(2, BigInt.from(100))),
        throwsArgumentError,
      );
    });

    test('a duplicate inside one step throws', () {
      final t = _g.V();
      expect(
        () => t.hasLabel(GValue('x', 'a'), GValue('x', 'b')),
        throwsArgumentError,
      );
      expect(t.gremlinLang.parameters, isEmpty);
      expect(
        t.hasLabel(GValue('x', 'a'), GValue('x', 'a')).gremlinLang.getGremlin(),
        'g.V().hasLabel(x,x)',
      );
    });
  });

  test('a failed step leaves the text and the parameters unchanged', () {
    final t = _g.V();
    expect(() => t.has('a', GValue('x', 1), Object()), throwsArgumentError);
    expect(t.gremlinLang.parameters, isEmpty);
    expect(t.gremlinLang.getGremlin(), 'g.V()');
    t.has('b', GValue('x', 2));
    expect(t.gremlinLang.getGremlin(), "g.V().has('b',x)");
    expect(t.gremlinLang.parameters, {'x': 2});
  });

  group('child traversals', () {
    test('their parameters are merged', () {
      final t = _g
          .V(GValue('x', 1))
          .where(Anon.has('a', GValue('y', 2)))
          .is_(P.within(Anon.has('b', GValue('z', 3))));
      expect(t.gremlinLang.parameters, {'x': 1, 'y': 2, 'z': 3});
    });

    test('a child parameter that conflicts throws', () {
      final t = _g.V(GValue('x', 1));
      expect(() => t.where(Anon.has('a', GValue('x', 2))), throwsArgumentError);
      expect(t.gremlinLang.getGremlin(), 'g.V(x)');
      expect(t.gremlinLang.parameters, {'x': 1});
    });
  });

  test('a clone has its own parameters', () {
    final t = _g.V().has('a', GValue('x', 1));
    final copy = t.clone().has('b', GValue('y', 2));
    t.has('c', GValue('z', 3));
    expect(t.gremlinLang.parameters, {'x': 1, 'z': 3});
    expect(copy.gremlinLang.parameters, {'x': 1, 'y': 2});
  });

  test('a source passes its parameters to the traversals it spawns', () {
    final source = _g.withSideEffect('a', 1);
    final t = source.V(GValue('x', 1));
    expect(t.gremlinLang.parameters, {'x': 1});
    expect(source.V().gremlinLang.parameters, isEmpty);
  });

  group('steps that take no GValue', () {
    final gv = GValue('x', 1);
    final cases = <String, void Function()>{
      'coin': () => _g.V().coin(gv),
      'constant': () => _g.V().constant(gv),
      'from': () => _g.addE('a').from(gv),
      'to': () => _g.addE('a').to(gv),
      '__.constant': () => Anon.constant(gv),
    };
    for (final MapEntry(key: step, value: call) in cases.entries) {
      test(step, () {
        expect(
          call,
          throwsA(
            isA<ArgumentError>().having(
              (e) => e.message,
              'message',
              contains('${step.replaceFirst('__.', '')}()'),
            ),
          ),
        );
      });
    }

    test('to(Direction, GValue...) is accepted', () {
      expect(
        _g.V().to(Direction.out, gv).gremlinLang.getGremlin(),
        'g.V().to(Direction.OUT,x)',
      );
    });
  });

  group('predicates', () {
    test('a P with a GValue renders its name', () {
      expect(
        _g.V().has('age', P.eq(GValue('x', 29))).gremlinLang.getGremlin(),
        "g.V().has('age',eq(x))",
      );
      final within = _g.V().is_(P.within(GValue('a', 1), 2)).gremlinLang;
      expect(within.getGremlin(), 'g.V().is(within(a,2))');
      expect(within.parameters, {'a': 1});
    });

    test('a TextP takes a GValue<String>', () {
      for (final p in [
        TextP.containing,
        TextP.notContaining,
        TextP.startingWith,
        TextP.notStartingWith,
        TextP.endingWith,
        TextP.notEndingWith,
        TextP.regex,
        TextP.notRegex,
      ]) {
        final gl = _g.V().has('name', p(GValue('x', 'ar'))).gremlinLang;
        expect(gl.getGremlin(), endsWith('(x))'));
        expect(gl.parameters, {'x': 'ar'});
      }
    });

    test('a TextP with a GValue that is not a String throws', () {
      expect(
        () => TextP.regex(GValue('x', 1)),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            contains('TextP.regex'),
          ),
        ),
      );
      expect(() => TextP.containing(GValue('x', null)), throwsArgumentError);
    });
  });

  test('the request sends the parameters', () {
    final gl = _g
        .V(GValue('x', 1))
        .has('name', GValue('n', 'marko'))
        .gremlinLang;
    final options = RequestOptions.fromGremlinLang(gl);
    expect(options.parameters, {'x': 1, 'n': 'marko'});
    final message = buildRequestMessage(
      gl.getGremlin(),
      'g',
      requestOptions: options,
    );
    expect(message.gremlin, "g.V(x).has('name',n)");
    expect(message.parameters, "['x':1,'n':'marko']");
    expect(
      RequestOptions.fromGremlinLang(_g.V().gremlinLang).parameters,
      isNull,
    );
  });

  test('value wrappers are equal by class and value', () {
    expect(GInt(1), GInt(1));
    expect(GInt(1).hashCode, GInt(1).hashCode);
    expect(GInt(1), isNot(GLong(1)));
    expect(GLong(1), GLong(1));
    expect(GShort(1), GShort(1));
    expect(GByte(1), GByte(1));
    expect(GShort(1), isNot(GByte(1)));
    expect(GFloat(1.5), GFloat(1.5));
    expect(GDouble(1.5), GDouble(1.5));
    expect(GFloat(1.5), isNot(GDouble(1.5)));
    expect(GChar(0x61), GChar(0x61));
    expect(GChar(0x61), isNot(GChar(0x62)));
    expect(GDecimal(2, BigInt.from(5)), GDecimal(2, BigInt.from(5)));
    expect(GDecimal(1, BigInt.from(10)), isNot(GDecimal(2, BigInt.from(100))));
  });
}
