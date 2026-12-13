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

import 'package:test/test.dart';
import 'package:uuid/uuid_value.dart';
import 'dart:io';

import 'package:gremlin_dart/src/process/anonymous_traversal.dart';
import 'package:gremlin_dart/src/process/graph_traversal.dart';
import 'package:gremlin_dart/src/process/traversal.dart';
import 'package:gremlin_dart/src/process/traversal_strategy.dart';
import 'package:gremlin_dart/src/structure/graph.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_reader.dart';
import 'package:gremlin_dart/src/structure/io/graph_binary/graph_binary_writer.dart';

void main() {
  GraphTraversalSource g() =>
      GraphTraversalSource(Graph(), TraversalStrategies());

  // ---------------------------------------------------------------------------
  // GraphTraversalSource.withoutStrategies
  // ---------------------------------------------------------------------------
  group('GraphTraversalSource.withoutStrategies', () {
    test('produces withoutStrategies source step with unquoted class name', () {
      final gs = g().withoutStrategies(['ConnectiveStrategy']);
      final gremlin = gs.gremlinLang.getGremlin();
      // Strategy names must be bare identifiers, not quoted strings.
      expect(gremlin, contains('withoutStrategies(ConnectiveStrategy)'));
      expect(gremlin, isNot(contains("'ConnectiveStrategy'")));
    });

    test(
      'multiple strategy names are unquoted identifiers separated by commas',
      () {
        final gs = g().withoutStrategies([
          'ReadOnlyStrategy',
          'OptionsStrategy',
        ]);
        final gremlin = gs.gremlinLang.getGremlin();
        expect(
          gremlin,
          contains('withoutStrategies(ReadOnlyStrategy,OptionsStrategy)'),
        );
        expect(gremlin, isNot(contains("'ReadOnlyStrategy'")));
        expect(gremlin, isNot(contains("'OptionsStrategy'")));
      },
    );

    test('does not mutate original source', () {
      final base = g();
      final gs1 = base.withoutStrategies(['ConnectiveStrategy']);
      final gs2 = base.withoutStrategies(['ReadOnlyStrategy']);
      expect(
        gs1.gremlinLang.getGremlin(),
        isNot(equals(gs2.gremlinLang.getGremlin())),
      );
      expect(
        base.gremlinLang.getGremlin(),
        isNot(contains('withoutStrategies')),
      );
    });

    test('can be chained with traversal steps', () {
      final t = g().withoutStrategies(['ConnectiveStrategy']).V();
      expect(t.gremlinLang.getGremlin(), contains('V()'));
    });

    test('can be combined with withStrategies', () {
      final gs = g().withStrategies([ReadOnlyStrategy()]).withoutStrategies([
        'EarlyLimitStrategy',
      ]);
      final gremlin = gs.gremlinLang.getGremlin();
      expect(gremlin, contains('withStrategies'));
      expect(gremlin, contains('withoutStrategies(EarlyLimitStrategy)'));
    });

    test('empty list produces no withoutStrategies step', () {
      final gs = g().withoutStrategies([]);
      final gremlin = gs.gremlinLang.getGremlin();
      expect(gremlin, isNot(contains('withoutStrategies')));
    });
  });

  // ---------------------------------------------------------------------------
  // GraphTraversalSource varargs steps: each takes its full positional count,
  // and a lone List is spread only where the step's declaration spreads it.
  // ---------------------------------------------------------------------------
  group('GraphTraversalSource varargs steps', () {
    String render(Object traversal) => switch (traversal) {
      GraphTraversal t => t.gremlinLang.getGremlin(),
      GraphTraversalSource s => s.gremlinLang.getGremlin(),
      _ => throw ArgumentError(traversal),
    };

    test('V and E take 6 ids and spread a lone List', () {
      expect(render(g().V(1, 2, 3, 4, 5, 6)), 'g.V(1,2,3,4,5,6)');
      expect(render(g().V([1, 2])), 'g.V(1,2)');
      expect(render(g().E(1, 2, 3, 4, 5, 6)), 'g.E(1,2,3,4,5,6)');
      expect(render(g().E([1, 2])), 'g.E(1,2)');
    });

    test('inject takes 30 values and does not spread a lone List', () {
      final values = List<int>.generate(30, (i) => i);
      expect(
        render(Function.apply(g().inject, values) as GraphTraversal),
        'g.inject(${values.join(',')})',
      );
      expect(render(g().inject([1, 2])), 'g.inject([1,2])');
    });

    test('union takes 4 traversals and spreads a lone List', () {
      expect(
        render(g().union(Anon.out(), Anon.in_(), Anon.both(), Anon.out())),
        'g.union(__.out(),__.in(),__.both(),__.out())',
      );
      expect(
        render(g().union([Anon.out(), Anon.in_()])),
        'g.union(__.out(),__.in())',
      );
    });

    test('addV takes 1 label and spreads a lone List', () {
      expect(render(g().addV('a')), "g.addV('a')");
      expect(render(g().addV(['a', 'b'])), "g.addV('a','b')");
    });

    test('withStrategies takes 4 strategies and spreads a lone List', () {
      final strategies = [
        ReadOnlyStrategy(),
        ReadOnlyStrategy(),
        ReadOnlyStrategy(),
        ReadOnlyStrategy(),
      ];
      expect(
        render(Function.apply(g().withStrategies, strategies)),
        'g.withStrategies(ReadOnlyStrategy,ReadOnlyStrategy,'
        'ReadOnlyStrategy,ReadOnlyStrategy)',
      );
      expect(
        render(g().withStrategies(strategies)),
        'g.withStrategies(ReadOnlyStrategy,ReadOnlyStrategy,'
        'ReadOnlyStrategy,ReadOnlyStrategy)',
      );
    });

    test('withoutStrategies takes 4 classes and spreads a lone List', () {
      expect(
        render(
          g().withoutStrategies(
            ReadOnlyStrategy,
            SeedStrategy,
            RepeatUnrollStrategy,
            ReadOnlyStrategy,
          ),
        ),
        'g.withoutStrategies(ReadOnlyStrategy,SeedStrategy,'
        'RepeatUnrollStrategy,ReadOnlyStrategy)',
      );
      expect(
        render(g().withoutStrategies([ReadOnlyStrategy, SeedStrategy])),
        'g.withoutStrategies(ReadOnlyStrategy,SeedStrategy)',
      );
    });

    test('an explicit null is sent as null', () {
      expect(render(g().addV(null)), 'g.addV(null)');
      expect(render(g().call(null)), 'g.call(null)');
      expect(render(g().call('a', null)), "g.call('a',null)");
      expect(
        render(g().call('a', null, Anon.out())),
        "g.call('a',null,__.out())",
      );
      expect(render(g().union(null)), 'g.union(null)');
      expect(render(g().union(Anon.out(), null)), 'g.union(__.out(),null)');
      expect(render(g().V(1, null)), 'g.V(1,null)');
      expect(render(g().withSack(1, null).V()), 'g.withSack(1,null).V()');
      expect(
        render(g().withSideEffect('a', 1, null).V()),
        "g.withSideEffect('a',1,null).V()",
      );
    });

    test('an omitted argument is not sent', () {
      expect(render(g().addV()), 'g.addV()');
      expect(render(g().call()), 'g.call()');
      expect(render(g().union()), 'g.union()');
      expect(render(g().withPath().V()), 'g.withPath().V()');
    });
  });

  // ---------------------------------------------------------------------------
  // Code-generation regressions
  // ---------------------------------------------------------------------------
  group('Generated traversal regressions', () {
    test('generator preserves every script in scenario order', () {
      final generator = File('build/generate.groovy').readAsStringSync();
      expect(generator, isNot(contains('scripts.last()')));
      expect(generator, contains('scripts.collect'));
      expect(generator, contains('translatedScripts.each'));

      final generated = File('test/feature/gremlin.dart').readAsStringSync();
      final scenario = RegExp(
        r"'data/Map\.feature::g_V_valuesXmapX_isXtypeOfXGType_MAPXX_countXlocalX':[\s\S]*?\n  \],",
      ).firstMatch(generated);
      expect(scenario, isNotNull);
      expect(scenario!.group(0), contains("g.addV('data').property('map'"));
      expect(scenario.group(0), contains("g.V().values('map')"));
    });

    test(
      'generated null inject scenario preserves explicit null arguments',
      () {
        final generated = File('test/feature/gremlin.dart').readAsStringSync();
        expect(generated, contains('g_injectXnull_1_3_nullX'));
        expect(generated, contains('g.inject(null, GInt(1), GInt(3), null)'));
      },
    );
  });

  // ---------------------------------------------------------------------------
  // Vararg/null preservation regressions
  // ---------------------------------------------------------------------------
  group('Traversal vararg regressions', () {
    test('an empty map argument serializes as an empty map', () {
      final gremlin = g().mergeV(<String, dynamic>{}).gremlinLang.getGremlin();
      expect(gremlin, 'g.mergeV([:])');
      expect(gremlin, isNot(contains('null:null')));
    });

    test('withSack two-argument form is not serialized as a nested list', () {
      final gremlin = g()
          .withSack(GInt(1), Operator.sum)
          .V()
          .gremlinLang
          .getGremlin();
      expect(gremlin, 'g.withSack(1,Operator.sum).V()');
      expect(gremlin, isNot(contains('[1,Operator.sum]')));
    });

    test('source inject preserves explicit nulls between values', () {
      final gremlin = g().inject(null, GInt(1), null).gremlinLang.getGremlin();
      expect(gremlin, 'g.inject(null,1,null)');
    });

    test('has preserves an explicit null value argument', () {
      expect(
        g().V().has('name', null).gremlinLang.getGremlin(),
        "g.V().has('name',null)",
      );
      expect(Anon.has('name').gremlinLang.getGremlin('__'), "__.has('name')");
      expect(
        Anon.has('name', null).gremlinLang.getGremlin('__'),
        "__.has('name',null)",
      );
    });

    test('with preserves an explicit null value argument', () {
      expect(
        g().V().with_('option').gremlinLang.getGremlin(),
        "g.V().with('option')",
      );
      expect(
        g().V().with_('option', null).gremlinLang.getGremlin(),
        "g.V().with('option',null)",
      );

      final source = g().with_('option', null);
      final options = source.gremlinLang.getOptionsStrategies();
      expect(options.single.configuration['option'], isNull);
    });

    test('collection steps preserve a single list argument', () {
      expect(
        g().V().combine(['a', 'b']).gremlinLang.getGremlin(),
        "g.V().combine(['a','b'])",
      );
      expect(
        g().V().difference(['a', 'b']).gremlinLang.getGremlin(),
        "g.V().difference(['a','b'])",
      );
    });

    test('map steps preserve explicit null varargs', () {
      expect(
        g().V().elementMap('name', 'age', null).gremlinLang.getGremlin(),
        "g.V().elementMap('name','age',null)",
      );
      expect(
        g().V().valueMap('name', 'age', null).gremlinLang.getGremlin(),
        "g.V().valueMap('name','age',null)",
      );
      expect(Anon.elementMap().gremlinLang.getGremlin('__'), '__.elementMap()');
      expect(
        Anon.valueMap(null).gremlinLang.getGremlin('__'),
        '__.valueMap(null)',
      );
    });

    test('anonymous inject preserves explicit nulls between values', () {
      final gremlin = Anon.inject(
        null,
        GInt(1),
        null,
      ).gremlinLang.getGremlin('__');
      expect(gremlin, '__.inject(null,1,null)');
    });

    test('anonymous source and mutation steps serialize correctly', () {
      expect(Anon.E().gremlinLang.getGremlin('__'), '__.E()');
      expect(Anon.out().gremlinLang.getGremlin('__'), '__.out()');
      expect(Anon.properties().gremlinLang.getGremlin('__'), '__.properties()');
      expect(
        Anon.sideEffect(Anon.identity()).gremlinLang.getGremlin('__'),
        '__.sideEffect(__.identity())',
      );
      expect(
        Anon.property(
          Cardinality.single,
          'age',
          GInt(22),
        ).gremlinLang.getGremlin('__'),
        "__.property(Cardinality.single,'age',22)",
      );
    });

    test('single list argument remains a single list argument', () {
      final gremlin = g().inject([null, GInt(1)]).gremlinLang.getGremlin();
      expect(gremlin, 'g.inject([null,1])');
    });

    test('an empty list argument is kept, not spread into no arguments', () {
      expect(g().V().hasId([]).gremlinLang.getGremlin(), 'g.V().hasId([])');
      // a non-empty lone list is still spread into varargs
      expect(
        g().V().hasId([1, 2]).gremlinLang.getGremlin(),
        'g.V().hasId(1,2)',
      );
    });

    test('newly widened steps accept their full generated arity', () {
      expect(g().V(1, 2, 3, 4).gremlinLang.getGremlin(), 'g.V(1,2,3,4)');
      expect(
        g().V().to(Direction.out, 'knows').gremlinLang.getGremlin(),
        "g.V().to(Direction.OUT,'knows')",
      );
      expect(
        Anon.repeat('a', Anon.out()).gremlinLang.getGremlin('__'),
        "__.repeat('a',__.out())",
      );
    });

    test('withStrategies and withoutStrategies accept varargs or a list', () {
      expect(
        g().withStrategies(ReadOnlyStrategy()).gremlinLang.getGremlin(),
        'g.withStrategies(ReadOnlyStrategy)',
      );
      expect(
        g()
            .withStrategies(
              SubgraphStrategy(
                vertices: Anon.has('name'),
                checkAdjacentVertices: false,
              ),
            )
            .gremlinLang
            .getGremlin(),
        "g.withStrategies(new SubgraphStrategy(vertices:__.has('name'),checkAdjacentVertices:false))",
      );
      // The list form remains supported alongside varargs.
      expect(
        g().withStrategies([ReadOnlyStrategy()]).gremlinLang.getGremlin(),
        'g.withStrategies(ReadOnlyStrategy)',
      );
      // a strategy class may be passed directly, as generated code does
      expect(
        g().withoutStrategies(RepeatUnrollStrategy).gremlinLang.getGremlin(),
        'g.withoutStrategies(RepeatUnrollStrategy)',
      );
      expect(
        g().withoutStrategies(SeedStrategy).gremlinLang.getGremlin(),
        'g.withoutStrategies(SeedStrategy)',
      );
      expect(
        () => g().withoutStrategies(DateTime).gremlinLang.getGremlin(),
        throwsArgumentError,
      );
    });

    test(
      'withoutStrategies ignores empty names rather than emitting a trailing comma',
      () {
        expect(
          g().withoutStrategies('A', '').gremlinLang.getGremlin(),
          'g.withoutStrategies(A)',
        );
        expect(g().withoutStrategies('').gremlinLang.getGremlin(), 'g');
      },
    );

    test('VertexProgramStrategy rejects a configuration key that repeats a '
        'named argument', () {
      expect(
        () => VertexProgramStrategy(workers: 2, configuration: {'workers': 3}),
        throwsA(
          isA<ArgumentError>().having(
            (e) => e.message,
            'message',
            contains("'workers'"),
          ),
        ),
      );
      expect(
        () => g().withComputer(workers: 2, configuration: {'workers': 3}),
        throwsArgumentError,
      );
      expect(
        VertexProgramStrategy(configuration: {'workers': 3}).configuration,
        {'workers': 3},
      );
    });

    test('withComputer uses a graphComputer given in configuration', () {
      expect(
        g()
            .withComputer(configuration: {'graphComputer': 'x.Y'})
            .V()
            .gremlinLang
            .getGremlin(),
        "g.withStrategies(new VertexProgramStrategy(graphComputer:'x.Y')).V()",
      );
      expect(
        g().withComputer(graphComputer: 'x.Y').V().gremlinLang.getGremlin(),
        "g.withStrategies(new VertexProgramStrategy(graphComputer:'x.Y')).V()",
      );
    });

    test('asPlainInt unwraps GInt/GLong for driver-side option values', () {
      // OptionsStrategy(evaluationTimeout: GInt(500)) used to throw a TypeError
      // when DriverRemoteConnection/Cluster cast the config value straight to
      // int; the same GInt literal a real user or generated scenario would use.
      expect(asPlainInt(GInt(500)), 500);
      expect(asPlainInt(GLong(500)), 500);
      expect(asPlainInt(500), 500);
      expect(asPlainInt(null), isNull);
    });

    test('strategyNameOf is stable and rejects unknown types', () {
      expect(strategyNameOf(ReadOnlyStrategy), 'ReadOnlyStrategy');
      expect(strategyNameOf(ReadOnlyStrategy()), 'ReadOnlyStrategy');
      expect(strategyNameOf('Custom'), 'Custom');
      expect(() => strategyNameOf(DateTime), throwsArgumentError);
    });

    test('generated feature traversal catalog does not regress', () {
      final generated = File('test/feature/gremlin.dart').readAsStringSync();
      final count = RegExp(
        r"^  '[^']+':\s*<Function>\[",
        multiLine: true,
      ).allMatches(generated).length;
      expect(count, greaterThanOrEqualTo(2100));
    });

    test('generated code escapes dollar signs in string literals', () {
      final generated = File('test/feature/gremlin.dart').readAsStringSync();
      // an unescaped \$ would be Dart string interpolation
      expect(generated, contains(r'MatchStep\$CountMatchAlgorithm'));
    });

    test('merge source steps preserve an explicit null argument', () {
      expect(g().mergeV(null).gremlinLang.getGremlin(), 'g.mergeV(null)');
      expect(g().mergeE(null).gremlinLang.getGremlin(), 'g.mergeE(null)');
    });

    test('merge traversal steps preserve an explicit null argument', () {
      expect(
        g().V().mergeV(null).gremlinLang.getGremlin(),
        'g.V().mergeV(null)',
      );
      expect(
        g().V().mergeE(null).gremlinLang.getGremlin(),
        'g.V().mergeE(null)',
      );
    });

    test('UUID values serialize as Gremlin UUID literals', () {
      final uuid = UuidValue.fromString('f47af10b-58cc-4372-a567-0f02b2f3d479');
      expect(
        g().inject(uuid).gremlinLang.getGremlin(),
        'g.inject(UUID("f47af10b-58cc-4372-a567-0f02b2f3d479"))',
      );
    });

    test('nested merge cardinality values are preserved', () {
      expect(
        g()
            .mergeV({'name': 'marko'})
            .option(Merge.onMatch, {'age': Cardinality.list(GInt(33))})
            .gremlinLang
            .getGremlin(),
        "g.mergeV(['name':'marko']).option(Merge.onMatch,['age':Cardinality.list(33)])",
      );
    });

    test('enum keys in merge maps serialize as parenthesized keys', () {
      expect(
        g()
            .mergeE({
              T.label: 'self',
              Direction.out: Merge.outV,
              Direction.in_: Merge.inV,
            })
            .gremlinLang
            .getGremlin(),
        "g.mergeE([(T.label):'self',(Direction.OUT):Merge.outV,(Direction.IN):Merge.inV])",
      );
    });

    test('cardinality values serialize as Gremlin cardinality literals', () {
      expect(
        g()
            .mergeV({'name': 'alice'})
            .option(Merge.onCreate, {'age': Cardinality.single(GInt(81))})
            .gremlinLang
            .getGremlin(),
        "g.mergeV(['name':'alice']).option(Merge.onCreate,['age':Cardinality.single(81)])",
      );
    });
  });

  // ---------------------------------------------------------------------------
  // Anonymous traversal statics that Java's __ does not have
  // ---------------------------------------------------------------------------
  test('each removed anonymous static is an analyzer error', () async {
    const fixture = 'test/fixtures/removed_api_anon_statics.dart';
    final lines = File(fixture).readAsLinesSync();
    final expected = <int>[
      for (var i = 0; i < lines.length; i++)
        if (lines[i].endsWith('// removed')) i + 1,
    ];
    expect(expected, hasLength(5));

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

  // ---------------------------------------------------------------------------
  // Names that could not produce a valid request
  // ---------------------------------------------------------------------------
  test('each removed name is an analyzer error', () async {
    const fixture = 'test/fixtures/removed_api.dart';
    final lines = File(fixture).readAsLinesSync();
    final expected = <int>[
      for (var i = 0; i < lines.length; i++)
        if (lines[i].endsWith('// removed')) i + 1,
    ];
    expect(expected, hasLength(7));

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

  // ---------------------------------------------------------------------------
  // GraphTraversal.disjunct
  // ---------------------------------------------------------------------------
  group('GraphTraversal.disjunct', () {
    test('produces disjunct step with list argument', () {
      final t = g().V().fold().disjunct(['marko', 'vadas']);
      expect(t.gremlinLang.getGremlin(), contains('disjunct'));
    });

    test('produces disjunct step with anonymous traversal argument', () {
      final t = g().V().fold().disjunct(Anon.V().fold());
      expect(t.gremlinLang.getGremlin(), contains('disjunct'));
    });

    test('disjunct is chainable', () {
      final t = g().V().fold().disjunct(['x']).count(Scope.local);
      final gremlin = t.gremlinLang.getGremlin();
      expect(gremlin, contains('disjunct'));
      expect(gremlin, contains('count'));
    });

    test('does not mutate a cloned parent traversal', () {
      final base = g().V().fold();
      final t1 = base.clone().disjunct(['x']);
      final t2 = base.clone().disjunct(['y']);
      expect(
        t1.gremlinLang.getGremlin(),
        isNot(equals(t2.gremlinLang.getGremlin())),
      );
    });
  });

  // ---------------------------------------------------------------------------
  // GChar wrapper
  // ---------------------------------------------------------------------------
  group('GChar', () {
    test('toStr returns single-character string for ASCII', () {
      expect(const GChar(0x41).toStr(), 'A');
      expect(const GChar(0x7A).toStr(), 'z');
    });

    test('toStr handles supplementary Unicode code points', () {
      expect(const GChar(0x1F600).toStr(), '\u{1F600}');
    });

    test('toString delegates to toStr', () {
      expect(const GChar(0x58).toString(), 'X');
    });
  });

  // ---------------------------------------------------------------------------
  // GraphBinary char round-trip via encodeValue / decodeValue
  // ---------------------------------------------------------------------------
  group('GraphBinary char round-trip', () {
    final writer = GraphBinaryWriter();
    final reader = GraphBinaryReader();

    test('ASCII char encodes and decodes correctly', () async {
      final bytes = writer.encodeValue(const GChar(0x41));
      expect(await reader.decodeValue(bytes), const GChar(0x41));
    });

    test('BMP Unicode char encodes and decodes correctly', () async {
      final bytes = writer.encodeValue(const GChar(0x00E9)); // é
      expect(await reader.decodeValue(bytes), const GChar(0x00E9));
    });

    test('supplementary plane char encodes and decodes correctly', () async {
      final bytes = writer.encodeValue(const GChar(0x1F600)); // 😀
      expect(await reader.decodeValue(bytes), const GChar(0x1F600));
    });

    test('type byte is 0x80 (DataType.char)', () {
      final bytes = writer.encodeValue(const GChar(0x41));
      expect(bytes[0], 0x80);
      expect(bytes[1], 0x00); // non-null value flag
    });

    test('encodes as UTF-8 (1 to 4 payload bytes after header)', () {
      // bytes[0] = type 0x80, bytes[1] = flag 0x00, then the UTF-8 bytes
      expect(writer.encodeValue(const GChar(0x41)), [0x80, 0x00, 0x41]);
      expect(writer.encodeValue(const GChar(0x00E9)), [0x80, 0x00, 0xC3, 0xA9]);
      expect(writer.encodeValue(const GChar(0x20AC)), [
        0x80,
        0x00,
        0xE2,
        0x82,
        0xAC,
      ]);
      expect(writer.encodeValue(const GChar(0x1F600)), [
        0x80,
        0x00,
        0xF0,
        0x9F,
        0x98,
        0x80,
      ]);
    });

    test('null writes unspecifiedNull (0xFE)', () {
      final bytes = writer.encodeValue(null);
      expect(bytes[0], 0xFE);
    });

    test('round-trip survives for all printable ASCII', () async {
      for (var cp = 0x20; cp <= 0x7E; cp++) {
        final bytes = writer.encodeValue(GChar(cp));
        final result = await reader.decodeValue(bytes);
        expect(
          result,
          GChar(cp),
          reason: 'code point 0x${cp.toRadixString(16)} failed',
        );
      }
    });
  });
}
