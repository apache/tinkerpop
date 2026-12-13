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
import 'package:test/test.dart';

// The argument rules of the navigation, mutation and filter steps, of the map
// and function steps, of the side-effect, branch and modulator steps and of P
// and TextP: each varargs step takes its full positional count and spreads a
// lone List only where its declaration does, an explicit null is sent as
// null, and an omitted argument is not sent.

GraphTraversal _v() => GraphTraversalSource(Graph(), TraversalStrategies()).V();

String _render(GraphTraversal t) => t.gremlinLang.getGremlin();

String _anon(GraphTraversal t) => t.gremlinLang.getGremlin('__');

void main() {
  group('varargs steps', () {
    test('V and E take 6 ids and spread a lone List', () {
      expect(_render(_v().V(1, 2, 3, 4, 5, 6)), 'g.V().V(1,2,3,4,5,6)');
      expect(_render(_v().V([1, 2])), 'g.V().V(1,2)');
      expect(_render(_v().E(1, 2, 3, 4, 5, 6)), 'g.V().E(1,2,3,4,5,6)');
      expect(_render(_v().E([1, 2])), 'g.V().E(1,2)');
    });

    test('the edge-label steps take 3 labels and spread a lone List', () {
      final steps = <String, GraphTraversal Function(GraphTraversal, List)>{
        'out': (t, a) => Function.apply(t.out, a) as GraphTraversal,
        'in': (t, a) => Function.apply(t.in_, a) as GraphTraversal,
        'both': (t, a) => Function.apply(t.both, a) as GraphTraversal,
        'outE': (t, a) => Function.apply(t.outE, a) as GraphTraversal,
        'inE': (t, a) => Function.apply(t.inE, a) as GraphTraversal,
        'bothE': (t, a) => Function.apply(t.bothE, a) as GraphTraversal,
      };
      for (final MapEntry(key: name, value: call) in steps.entries) {
        expect(
          _render(call(_v(), ['a', 'b', 'c'])),
          "g.V().$name('a','b','c')",
        );
        expect(
          _render(
            call(_v(), [
              ['a', 'b'],
            ]),
          ),
          "g.V().$name('a','b')",
        );
      }
    });

    test('hasId, hasKey and hasLabel take 3 values and spread a lone List', () {
      expect(_render(_v().hasId(1, 2, 3)), 'g.V().hasId(1,2,3)');
      expect(_render(_v().hasId([1, 2])), 'g.V().hasId(1,2)');
      expect(_render(_v().hasKey('a', 'b', 'c')), "g.V().hasKey('a','b','c')");
      expect(_render(_v().hasKey(['a', 'b'])), "g.V().hasKey('a','b')");
      expect(
        _render(_v().hasLabel('a', 'b', 'c')),
        "g.V().hasLabel('a','b','c')",
      );
      expect(_render(_v().hasLabel(['a', 'b'])), "g.V().hasLabel('a','b')");
    });

    test('hasValue takes 3 values and never spreads a List', () {
      expect(_render(_v().hasValue(1, 2, 3)), 'g.V().hasValue(1,2,3)');
      expect(
        _render(_v().properties().hasValue([1, 2])),
        'g.V().properties().hasValue([1,2])',
      );
    });

    test('has never spreads a List', () {
      expect(_render(_v().has('a', [1, 2])), "g.V().has('a',[1,2])");
      expect(_render(_v().has(['a'])), "g.V().has(['a'])");
    });

    test('and and or take 4 traversals and spread a lone List', () {
      final four = [Anon.out(), Anon.in_(), Anon.both(), Anon.out()];
      expect(
        _render(Function.apply(_v().and, four) as GraphTraversal),
        'g.V().and(__.out(),__.in(),__.both(),__.out())',
      );
      expect(
        _render(_v().and([Anon.out(), Anon.in_()])),
        'g.V().and(__.out(),__.in())',
      );
      expect(
        _render(
          Function.apply(_v().or, [
                Anon.out(),
                Anon.in_(),
                Anon.both(),
                Anon.out(),
              ])
              as GraphTraversal,
        ),
        'g.V().or(__.out(),__.in(),__.both(),__.out())',
      );
      expect(
        _render(_v().or([Anon.out(), Anon.in_()])),
        'g.V().or(__.out(),__.in())',
      );
    });

    test('dedup takes 3 arguments and spreads a List after a Scope', () {
      expect(_render(_v().dedup('a', 'b', 'c')), "g.V().dedup('a','b','c')");
      expect(_render(_v().dedup(['a', 'b'])), "g.V().dedup('a','b')");
      expect(
        _render(_v().dedup(Scope.local, 'a', 'b')),
        "g.V().dedup(Scope.local,'a','b')",
      );
      expect(
        _render(_v().dedup(Scope.local, ['a', 'b', 'c'])),
        "g.V().dedup(Scope.local,'a','b','c')",
      );
    });

    test('to and toE take a direction and 3 labels and spread a List', () {
      expect(
        _render(_v().to(Direction.out, 'a', 'b', 'c')),
        "g.V().to(Direction.OUT,'a','b','c')",
      );
      expect(
        _render(_v().to(Direction.out, ['a', 'b', 'c', 'd'])),
        "g.V().to(Direction.OUT,'a','b','c','d')",
      );
      expect(
        _render(_v().toE(Direction.out, 'a', 'b', 'c')),
        "g.V().toE(Direction.OUT,'a','b','c')",
      );
      expect(
        _render(_v().toE(Direction.out, ['a', 'b', 'c', 'd'])),
        "g.V().toE(Direction.OUT,'a','b','c','d')",
      );
    });

    test('property takes 8 arguments and never spreads a List', () {
      expect(
        _render(_v().property(Cardinality.list, 'a', 1, 'b', 2, 'c', 3, 'd')),
        "g.V().property(Cardinality.list,'a',1,'b',2,'c',3,'d')",
      );
      expect(_render(_v().property(['a', 1])), "g.V().property(['a',1])");
    });

    test('addV takes 1 label and spreads a lone List', () {
      expect(_render(_v().addV('a')), "g.V().addV('a')");
      expect(_render(_v().addV(['a', 'b'])), "g.V().addV('a','b')");
    });
  });

  group('explicit null and omitted arguments', () {
    test('an explicit null is sent as null', () {
      expect(_render(_v().addV(null)), 'g.V().addV(null)');
      expect(_render(_v().where('a', null)), "g.V().where('a',null)");
      expect(_render(_v().and(null)), 'g.V().and(null)');
      expect(_render(_v().or(Anon.out(), null)), 'g.V().or(__.out(),null)');
      expect(
        _render(_v().limit(Scope.local, null)),
        'g.V().limit(Scope.local,null)',
      );
      expect(_render(_v().tail(null)), 'g.V().tail(null)');
      expect(
        _render(_v().tail(Scope.local, null)),
        'g.V().tail(Scope.local,null)',
      );
      expect(_render(_v().range(1, 2, null)), 'g.V().range(1,2,null)');
      expect(
        _render(_v().skip(Scope.local, null)),
        'g.V().skip(Scope.local,null)',
      );
      expect(
        _render(_v().sample(Scope.local, null)),
        'g.V().sample(Scope.local,null)',
      );
      expect(_render(_v().has('a', 'b', null)), "g.V().has('a','b',null)");
      expect(_render(_v().hasValue(1, null)), 'g.V().hasValue(1,null)');
      expect(
        _render(_v().to(Direction.out, null)),
        'g.V().to(Direction.OUT,null)',
      );
    });

    test('an omitted argument is not sent', () {
      expect(_render(_v().addV()), 'g.V().addV()');
      expect(_render(_v().and()), 'g.V().and()');
      expect(_render(_v().tail()), 'g.V().tail()');
      expect(_render(_v().tail(Scope.local)), 'g.V().tail(Scope.local)');
      expect(_render(_v().limit(1)), 'g.V().limit(1)');
      expect(_render(_v().range(1, 2)), 'g.V().range(1,2)');
      expect(_render(_v().skip(1)), 'g.V().skip(1)');
      expect(_render(_v().sample(1)), 'g.V().sample(1)');
      expect(_render(_v().where(P.eq('a'))), "g.V().where(eq('a'))");
      expect(_render(_v().to(Direction.out)), 'g.V().to(Direction.OUT)');
    });

    test(
      'the anonymous forms of the same steps still omit what is left out',
      () {
        expect(_anon(Anon.addV()), '__.addV()');
        expect(_anon(Anon.where(P.eq('a'))), "__.where(eq('a'))");
        expect(_anon(Anon.and(Anon.out())), '__.and(__.out())');
        expect(_anon(Anon.or(Anon.out())), '__.or(__.out())');
        expect(_anon(Anon.limit(1)), '__.limit(1)');
        expect(_anon(Anon.tail()), '__.tail()');
        expect(_anon(Anon.range(1, 2)), '__.range(1,2)');
        expect(_anon(Anon.skip(1)), '__.skip(1)');
        expect(_anon(Anon.sample(1)), '__.sample(1)');
      },
    );
  });

  group('map and function steps', () {
    test('the property-key steps take their full count and spread a List', () {
      expect(_render(_v().values('a', 'b', 'c')), "g.V().values('a','b','c')");
      expect(_render(_v().values(['a', 'b'])), "g.V().values('a','b')");
      expect(
        _render(_v().properties('a', 'b', 'c')),
        "g.V().properties('a','b','c')",
      );
      expect(_render(_v().properties(['a', 'b'])), "g.V().properties('a','b')");
      expect(
        _render(_v().propertyMap('a', 'b', 'c', 'd')),
        "g.V().propertyMap('a','b','c','d')",
      );
      expect(
        _render(_v().propertyMap(['a', 'b'])),
        "g.V().propertyMap('a','b')",
      );
      expect(
        _render(_v().elementMap('a', 'b', 'c', 'd')),
        "g.V().elementMap('a','b','c','d')",
      );
      expect(_render(_v().elementMap(['a', 'b'])), "g.V().elementMap('a','b')");
    });

    test('valueMap takes 4 arguments and spreads a List after a boolean', () {
      expect(
        _render(_v().valueMap('a', 'b', 'c', 'd')),
        "g.V().valueMap('a','b','c','d')",
      );
      expect(_render(_v().valueMap(['a', 'b'])), "g.V().valueMap('a','b')");
      expect(
        _render(_v().valueMap(true, 'a', 'b', 'c')),
        "g.V().valueMap(true,'a','b','c')",
      );
      expect(
        _render(_v().valueMap(true, ['a', 'b', 'c', 'd'])),
        "g.V().valueMap(true,'a','b','c','d')",
      );
    });

    test('concat takes 3 arguments and spreads a lone List', () {
      expect(_render(_v().concat('a', 'b', 'c')), "g.V().concat('a','b','c')");
      expect(_render(_v().concat(['a', 'b'])), "g.V().concat('a','b')");
    });

    test('project takes a key and 3 more and spreads a List after the key', () {
      expect(
        _render(_v().project('a', 'b', 'c', 'd')),
        "g.V().project('a','b','c','d')",
      );
      expect(
        _render(_v().project('a', ['b', 'c', 'd', 'e'])),
        "g.V().project('a','b','c','d','e')",
      );
    });

    test('select takes 4 arguments and spreads a List, after a Pop too', () {
      expect(
        _render(_v().select('a', 'b', 'c', 'd')),
        "g.V().select('a','b','c','d')",
      );
      expect(
        _render(_v().select(['a', 'b', 'c', 'd', 'e'])),
        "g.V().select('a','b','c','d','e')",
      );
      expect(
        _render(_v().select(Pop.last, 'a', 'b', 'c')),
        "g.V().select(Pop.last,'a','b','c')",
      );
      expect(
        _render(_v().select(Pop.last, ['a', 'b', 'c', 'd'])),
        "g.V().select(Pop.last,'a','b','c','d')",
      );
    });

    test('an explicit null is sent as null', () {
      expect(
        _render(_v().fold(null, Operator.sum)),
        'g.V().fold(null,Operator.sum)',
      );
      expect(_render(_v().select('a', null)), "g.V().select('a',null)");
      expect(
        _render(_v().replace(Scope.local, 'a', null)),
        "g.V().replace(Scope.local,'a',null)",
      );
      expect(_render(_v().split('a', null)), "g.V().split('a',null)");
      expect(_render(_v().substring(1, null)), 'g.V().substring(1,null)');
      expect(_render(_v().count(null)), 'g.V().count(null)');
      expect(_render(_v().order(null)), 'g.V().order(null)');
      expect(_render(_v().toLower(null)), 'g.V().toLower(null)');
      expect(_render(_v().length(null)), 'g.V().length(null)');
      expect(_render(_v().asNumber(null)), 'g.V().asNumber(null)');
      expect(_render(_v().groupCount(null)), 'g.V().groupCount(null)');
      expect(_render(_v().tree(null)), 'g.V().tree(null)');
      expect(_render(_v().loops(null)), 'g.V().loops(null)');
    });

    test('an omitted argument is not sent', () {
      expect(_render(_v().fold()), 'g.V().fold()');
      expect(_render(_v().select('a')), "g.V().select('a')");
      expect(_render(_v().replace('a', 'b')), "g.V().replace('a','b')");
      expect(_render(_v().split('a')), "g.V().split('a')");
      expect(_render(_v().substring(1)), 'g.V().substring(1)');
      for (final MapEntry(key: name, value: step)
          in <String, GraphTraversal Function(GraphTraversal)>{
            'count': (t) => t.count(),
            'sum': (t) => t.sum(),
            'max': (t) => t.max(),
            'min': (t) => t.min(),
            'mean': (t) => t.mean(),
            'order': (t) => t.order(),
            'group': (t) => t.group(),
            'groupCount': (t) => t.groupCount(),
            'tree': (t) => t.tree(),
            'loops': (t) => t.loops(),
            'toLower': (t) => t.toLower(),
            'toUpper': (t) => t.toUpper(),
            'trim': (t) => t.trim(),
            'lTrim': (t) => t.lTrim(),
            'rTrim': (t) => t.rTrim(),
            'length': (t) => t.length(),
            'asString': (t) => t.asString(),
            'asNumber': (t) => t.asNumber(),
          }.entries) {
        expect(_render(step(_v())), 'g.V().$name()');
      }
    });

    test('the anonymous forms still omit what is left out', () {
      expect(_anon(Anon.fold()), '__.fold()');
      expect(_anon(Anon.select('a')), "__.select('a')");
      expect(_anon(Anon.split('a')), "__.split('a')");
      expect(_anon(Anon.count()), '__.count()');
      expect(_anon(Anon.order()), '__.order()');
      expect(_anon(Anon.length()), '__.length()');
      expect(_anon(Anon.group()), '__.group()');
      expect(_anon(Anon.groupCount()), '__.groupCount()');
      expect(_anon(Anon.tree()), '__.tree()');
      expect(_anon(Anon.loops()), '__.loops()');
    });

    test('the one-value steps take exactly one argument', () {
      final t = _v();
      for (final step in <Function>[
        t.combine,
        t.difference,
        t.intersect,
        t.product,
        t.merge,
        t.dateDiff,
      ]) {
        expect(
          () => Function.apply(step, [1, 2]),
          throwsA(isA<NoSuchMethodError>()),
        );
      }
      expect(_render(_v().combine([1, 2])), 'g.V().combine([1,2])');
      expect(_render(_v().dateDiff(Anon.out())), 'g.V().dateDiff(__.out())');
    });
  });

  group('side-effect, branch and modulator steps', () {
    test('as and cap take a label and 2 more and spread a List after it', () {
      expect(_render(_v().as('a', 'b', 'c')), "g.V().as('a','b','c')");
      expect(
        _render(_v().as('a', ['b', 'c', 'd'])),
        "g.V().as('a','b','c','d')",
      );
      expect(_render(_v().cap('a', 'b', 'c')), "g.V().cap('a','b','c')");
      expect(
        _render(_v().cap('a', ['b', 'c', 'd'])),
        "g.V().cap('a','b','c','d')",
      );
    });

    test('union and coalesce take 4 traversals and spread a lone List', () {
      final a = Anon.out(), b = Anon.in_(), c = Anon.both(), d = Anon.out();
      expect(
        _render(_v().union(a, b, c, d)),
        'g.V().union(__.out(),__.in(),__.both(),__.out())',
      );
      expect(
        _render(_v().union([a, b, c, d, Anon.in_()])),
        'g.V().union(__.out(),__.in(),__.both(),__.out(),__.in())',
      );
      expect(
        _render(_v().coalesce(a, b, c, d)),
        'g.V().coalesce(__.out(),__.in(),__.both(),__.out())',
      );
      expect(
        _render(_v().coalesce([a, b, c, d, Anon.in_()])),
        'g.V().coalesce(__.out(),__.in(),__.both(),__.out(),__.in())',
      );
    });

    test('match takes 6 traversals and spreads a lone List', () {
      final ts = [for (var i = 0; i < 7; i++) Anon.as('a$i').out()];
      final rendered = [for (var i = 0; i < 7; i++) "__.as('a$i').out()"];
      expect(
        _render(_v().match(ts[0], ts[1], ts[2], ts[3], ts[4], ts[5])),
        'g.V().match(${rendered.take(6).join(',')})',
      );
      expect(_render(_v().match(ts)), 'g.V().match(${rendered.join(',')})');
    });

    test('match with a String query takes only a params map', () {
      expect(_render(_v().match('a')), "g.V().match('a')");
      expect(_render(_v().match('a', {'a': 1})), "g.V().match('a',['a':1])");
      expect(_render(_v().match('a', null)), "g.V().match('a',null)");
      expect(() => _v().match('a', {'a': 1}, Anon.out()), throwsArgumentError);
    });

    test('option and with never spread a List', () {
      expect(
        _render(_v().option(Merge.onCreate, [1, 2])),
        'g.V().option(Merge.onCreate,[1,2])',
      );
      expect(_render(_v().with_('a', [1, 2])), "g.V().with('a',[1,2])");
    });

    test('an explicit null is sent as null', () {
      expect(_render(_v().as('a', null)), "g.V().as('a',null)");
      expect(_render(_v().cap('a', null)), "g.V().cap('a',null)");
      expect(_render(_v().barrier(null)), 'g.V().barrier(null)');
      expect(_render(_v().by(null)), 'g.V().by(null)');
      expect(_render(_v().by('a', null)), "g.V().by('a',null)");
      expect(_render(_v().call('a', null)), "g.V().call('a',null)");
      expect(
        _render(_v().call('a', {'a': 1}, null)),
        "g.V().call('a',['a':1],null)",
      );
      expect(
        _render(_v().choose(Anon.out(), null)),
        'g.V().choose(__.out(),null)',
      );
      expect(
        _render(_v().union(Anon.out(), null)),
        'g.V().union(__.out(),null)',
      );
      expect(
        _render(_v().coalesce(Anon.out(), null)),
        'g.V().coalesce(__.out(),null)',
      );
      expect(_render(_v().emit(null)), 'g.V().emit(null)');
      expect(_render(_v().fail(null)), 'g.V().fail(null)');
      expect(_render(_v().inject(null)), 'g.V().inject(null)');
      expect(
        _render(_v().option(Merge.onCreate, null)),
        'g.V().option(Merge.onCreate,null)',
      );
      expect(_render(_v().pageRank(null)), 'g.V().pageRank(null)');
      expect(_render(_v().profile(null)), 'g.V().profile(null)');
      expect(
        _render(_v().repeat(null, Anon.out())),
        'g.V().repeat(null,__.out())',
      );
      expect(_render(_v().sack(null)), 'g.V().sack(null)');
      expect(_render(_v().with_('a', null)), "g.V().with('a',null)");
    });

    test('an omitted argument is not sent', () {
      for (final MapEntry(key: name, value: step)
          in <String, GraphTraversal Function(GraphTraversal)>{
            'barrier': (t) => t.barrier(),
            'by': (t) => t.by(),
            'coalesce': (t) => t.coalesce(),
            'emit': (t) => t.emit(),
            'fail': (t) => t.fail(),
            'pageRank': (t) => t.pageRank(),
            'profile': (t) => t.profile(),
            'sack': (t) => t.sack(),
            'union': (t) => t.union(),
          }.entries) {
        expect(_render(step(_v())), 'g.V().$name()');
      }
      expect(_render(_v().by('a')), "g.V().by('a')");
      expect(_render(_v().call('a')), "g.V().call('a')");
      expect(_render(_v().cap('a')), "g.V().cap('a')");
      expect(_render(_v().choose(Anon.out())), 'g.V().choose(__.out())');
      expect(_render(_v().repeat(Anon.out())), 'g.V().repeat(__.out())');
      expect(_render(_v().with_('a')), "g.V().with('a')");
    });

    test('the anonymous forms still omit what is left out', () {
      expect(_anon(Anon.call('a')), "__.call('a')");
      expect(_anon(Anon.choose(Anon.out())), '__.choose(__.out())');
      expect(_anon(Anon.union(Anon.out())), '__.union(__.out())');
      expect(_anon(Anon.coalesce(Anon.out())), '__.coalesce(__.out())');
      expect(_anon(Anon.repeat(Anon.out())), '__.repeat(__.out())');
      expect(_anon(Anon.emit()), '__.emit()');
      expect(_anon(Anon.match(Anon.out())), '__.match(__.out())');
      expect(_anon(Anon.sack()), '__.sack()');
      expect(_anon(Anon.fail()), '__.fail()');
      expect(_anon(Anon.aggregate('a')), "__.aggregate('a')");
    });

    test('aggregate takes one key', () {
      expect(_render(_v().aggregate('a')), "g.V().aggregate('a')");
      expect(
        () => Function.apply(_v().aggregate, [Scope.local, 'a']),
        throwsA(isA<NoSuchMethodError>()),
      );
    });
  });

  group('anonymous statics', () {
    test(
      'cap sends only the keys passed and spreads a List after the first',
      () {
        expect(_anon(Anon.cap('x')), "__.cap('x')");
        expect(_anon(Anon.cap('a', ['b', 'c'])), "__.cap('a','b','c')");
        expect(_anon(Anon.cap('a', null)), "__.cap('a',null)");
      },
    );

    test('V and E take 6 ids and spread a lone List', () {
      expect(_anon(Anon.V(1, 2, 3, 4, 5, 6)), '__.V(1,2,3,4,5,6)');
      expect(_anon(Anon.V([1, 2])), '__.V(1,2)');
      expect(_anon(Anon.V(null)), '__.V(null)');
      expect(_anon(Anon.E([1, 2])), '__.E(1,2)');
    });

    test('inject and property never spread a List', () {
      expect(_anon(Anon.inject([1, 2])), '__.inject([1,2])');
      expect(_anon(Anon.property('a', [1, 2])), "__.property('a',[1,2])");
      expect(_anon(Anon.property(['a', 1])), "__.property(['a',1])");
    });

    test('the map steps take their keys as one List', () {
      expect(_anon(Anon.elementMap(['a', 'b'])), "__.elementMap('a','b')");
      expect(_anon(Anon.propertyMap(['a', 'b'])), "__.propertyMap('a','b')");
      expect(_anon(Anon.valueMap(['a', 'b'])), "__.valueMap('a','b')");
      expect(
        _anon(Anon.valueMap(true, ['a', 'b'])),
        "__.valueMap(true,'a','b')",
      );
      expect(_anon(Anon.valueMap(true, null)), '__.valueMap(true,null)');
    });

    test('union, coalesce and concat take no required argument', () {
      expect(_anon(Anon.union()), '__.union()');
      expect(_anon(Anon.coalesce()), '__.coalesce()');
      expect(_anon(Anon.concat()), '__.concat()');
    });

    test('filter is the step name', () {
      expect(_anon(Anon.filter(P.gt(1))), '__.filter(gt(1))');
      expect(_anon(Anon.filter(Anon.out())), '__.filter(__.out())');
    });
  });

  group('from and to', () {
    test('a Vertex is sent as __.V(id)', () {
      final g = GraphTraversalSource(Graph(), TraversalStrategies());
      expect(
        _render(
          g
              .addE('x')
              .from(Vertex(1, labels: const ['v']))
              .to(Vertex(2, labels: const ['v'])),
        ),
        "g.addE('x').from(__.V(1)).to(__.V(2))",
      );
      expect(
        _render(g.addE('x').from('a').to('b')),
        "g.addE('x').from('a').to('b')",
      );
    });
  });

  group('P and TextP', () {
    test('compare by operator, operand type and operand value', () {
      expect(P.gt(1), P.gt(1));
      expect(P.gt(1).hashCode, P.gt(1).hashCode);
      expect(P.gt(1), isNot(P.gt(1.0)));
      expect(P.gt(1), isNot(P.gte(1)));
      expect(P.between(1, 2), P.between(1, 2));
      expect(P.between(1, 2), isNot(P.between(1, 3)));
      expect(P.between(1, null), isNot(P.eq(1)));
      expect(P.within(1, 2), P.within([1, 2]));
      expect(P.within(1, 2).hashCode, P.within([1, 2]).hashCode);
      expect(P.within(1, 2), isNot(P.within(1, 2.0)));
      expect(P.gt(1).and(P.lt(3)), P.gt(1).and(P.lt(3)));
      expect(TextP.containing('a'), TextP.containing('a'));
      expect(TextP.containing('a').hashCode, TextP.containing('a').hashCode);
      expect(TextP.containing('a'), isNot(TextP.containing('b')));
      expect(TextP.containing('a'), isNot(P('containing', 'a')));
      expect({P.gt(1), P.gt(1), P.gt(2)}, hasLength(2));
    });

    test('an explicit null operand is sent as null', () {
      expect(
        _render(_v().is_(P.between(1, null))),
        'g.V().is(between(1,null))',
      );
      expect(_render(_v().is_(P.inside(null, 2))), 'g.V().is(inside(null,2))');
      expect(
        _render(_v().is_(P.outside(1, null))),
        'g.V().is(outside(1,null))',
      );
      expect(_render(_v().is_(P.eq(null))), 'g.V().is(eq(null))');
      expect(
        _render(_v().has('a', TextP.containing(null))),
        "g.V().has('a',containing(null))",
      );
    });

    test('the TextP text factories take a String or a traversal', () {
      expect(
        _render(_v().has('name', TextP.startingWith(Anon.constant('m')))),
        "g.V().has('name',startingWith(__.constant('m')))",
      );
      expect(
        _render(_v().has('name', TextP.notEndingWith(Anon.values('name')))),
        "g.V().has('name',notEndingWith(__.values('name')))",
      );
      expect(
        _render(_v().has('name', TextP.regex('^m'))),
        "g.V().has('name',regex('^m'))",
      );
    });

    test('a TextP factory rejects any other value', () {
      expect(
        () => TextP.containing(1),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            allOf(contains('TextP.containing'), contains('traversal')),
          ),
        ),
      );
      expect(
        () => TextP.regex(Anon.constant('m')),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            allOf(contains('TextP.regex'), isNot(contains('traversal'))),
          ),
        ),
      );
      expect(() => TextP.notRegex(1), throwsArgumentError);
    });

    test('a TextP is a P', () {
      expect(TextP.startingWith('a'), isA<P>());
      expect(
        _render(_v().all(TextP.startingWith('a'))),
        "g.V().all(startingWith('a'))",
      );
    });
  });

  group('match(String) and the multi-label steps', () {
    final g = GraphTraversalSource(Graph(), TraversalStrategies());

    test('the source match takes a query and an optional params map', () {
      expect(
        _render(g.match('MATCH (n) RETURN n')),
        "g.match('MATCH (n) RETURN n')",
      );
      expect(
        _render(g.match('MATCH (n) RETURN n', {'a': 1})),
        "g.match('MATCH (n) RETURN n',['a':1])",
      );
      expect(_render(g.match('q', null)), "g.match('q',null)");
      expect(
        () => Function.apply(g.match, [
          'q',
          {'a': 1},
          Anon.out(),
        ]),
        throwsA(isA<NoSuchMethodError>()),
      );
    });

    test('the anonymous match with a String query takes only a params map', () {
      expect(_anon(Anon.match('q')), "__.match('q')");
      expect(_anon(Anon.match('q', null)), "__.match('q',null)");
      expect(() => Anon.match('q', {'a': 1}, Anon.out()), throwsArgumentError);
    });

    test('addLabel and dropLabel take 3 labels and spread a lone List', () {
      final steps = <String, GraphTraversal Function(GraphTraversal, List)>{
        'addLabel': (t, a) => Function.apply(t.addLabel, a) as GraphTraversal,
        'dropLabel': (t, a) => Function.apply(t.dropLabel, a) as GraphTraversal,
      };
      for (final MapEntry(key: name, value: call) in steps.entries) {
        expect(
          _render(call(_v(), ['a', 'b', 'c'])),
          "g.V().$name('a','b','c')",
        );
        expect(
          _render(
            call(_v(), [
              ['a', 'b', 'c', 'd'],
            ]),
          ),
          "g.V().$name('a','b','c','d')",
        );
        expect(
          _render(call(_v(), [Anon.constant('a'), Anon.constant('b')])),
          "g.V().$name(__.constant('a'),__.constant('b'))",
        );
        expect(
          () => call(_v(), ['a', 'b', 'c', 'd']),
          throwsA(isA<NoSuchMethodError>()),
        );
      }
      expect(_anon(Anon.addLabel(['a', 'b'])), "__.addLabel('a','b')");
      expect(_anon(Anon.dropLabel('a', 'b', 'c')), "__.dropLabel('a','b','c')");
    });

    test('labels, dropLabels and value take no argument', () {
      expect(_render(_v().labels()), 'g.V().labels()');
      expect(_render(_v().dropLabels()), 'g.V().dropLabels()');
      expect(_anon(Anon.labels()), '__.labels()');
      expect(_anon(Anon.dropLabels()), '__.dropLabels()');
      expect(_anon(Anon.value()), '__.value()');
    });

    test('addV takes several labels as a List', () {
      expect(_render(g.addV(['a', 'b'])), "g.addV('a','b')");
      expect(_render(_v().addV(['a', 'b'])), "g.V().addV('a','b')");
      expect(_anon(Anon.addV(['a', 'b'])), "__.addV('a','b')");
      expect(
        _render(g.addV([Anon.constant('a'), Anon.constant('b')])),
        "g.addV(__.constant('a'),__.constant('b'))",
      );
    });
  });
}
