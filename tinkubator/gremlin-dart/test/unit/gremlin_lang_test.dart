// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0

import 'dart:typed_data';

import 'package:test/test.dart';
import 'package:gremlin_dart/gremlin_dart.dart';

void main() {
  group('GremlinLang', () {
    test('builds basic traversal string', () {
      final gl = GremlinLang();
      gl.addStep('V');
      gl.addStep('hasLabel', ['person']);
      expect(gl.getGremlin(), 'g.V().hasLabel(\'person\')');
    });

    test('serialises int32 without suffix', () {
      final gl = GremlinLang();
      gl.addStep('has', ['age', P.gt(30)]);
      expect(gl.getGremlin(), contains("gt(30)"));
    });

    test('serialises long with L suffix', () {
      final gl = GremlinLang();
      gl.addStep('has', ['count', P.gt(GLong(9999999999))]);
      expect(gl.getGremlin(), contains('9999999999L'));
    });

    test('serialises string with single quotes', () {
      final gl = GremlinLang();
      gl.addStep('hasLabel', ['person']);
      expect(gl.getGremlin(), contains("'person'"));
    });

    test('serialises list', () {
      final gl = GremlinLang();
      gl.addStep('hasLabel', [
        ['person', 'software'],
      ]);
      expect(gl.getGremlin(), contains("['person','software']"));
    });

    test('serialises null', () {
      final gl = GremlinLang();
      gl.addStep('has', ['age', null]);
      expect(gl.getGremlin(), contains('null'));
    });

    test('serialises a token', () {
      final gl = GremlinLang();
      gl.addStep('order', [Order.asc]);
      expect(gl.getGremlin(), contains('Order.asc'));
    });

    test('serialises P.within', () {
      final gl = GremlinLang();
      gl.addStep('has', [
        'age',
        P.within([1, 2, 3]),
      ]);
      expect(gl.getGremlin(), contains("within([1,2,3])"));
    });
  });

  group('P predicates', () {
    test('eq', () => expect(P.eq(1).toString(), "eq(1)"));
    test('neq', () => expect(P.neq(1).toString(), "neq(1)"));
    test('gt', () => expect(P.gt(5).toString(), "gt(5)"));
    test(
      'between',
      () => expect(P.between(1, 10).toString(), "between(1, 10)"),
    );
    test(
      'within list',
      () => expect(P.within([1, 2]).toString(), contains('within')),
    );
  });

  group('TextP predicates', () {
    test(
      'containing',
      () => expect(TextP.containing('foo').toString(), "containing('foo')"),
    );
    test(
      'startingWith',
      () => expect(TextP.startingWith('bar').toString(), "startingWith('bar')"),
    );
  });

  group('RequestMessage', () {
    test('build creates message with gremlin field', () {
      final msg = RequestMessage.build(
        'g.V()',
      ).addG('g').addBulkResults(true).create();
      expect(msg.gremlin, 'g.V()');
      expect(msg.g, 'g');
      expect(msg.bulkResults, true);
      expect(msg.language, 'gremlin-lang');
    });

    test('toJson includes all set fields', () {
      final msg = RequestMessage.build(
        'g.V()',
      ).addG('g').addTimeoutMillis(3000).addBatchSize(64).create();
      final json = msg.toJson();
      expect(json['gremlin'], 'g.V()');
      expect(json['g'], 'g');
      expect(json['timeoutMillis'], 3000);
      expect(json['batchSize'], 64);
    });
  });

  group('GraphTraversal DSL', () {
    late GraphTraversalSource g;

    setUp(() {
      // Build a source without a remote connection for string-generation tests
      g = GraphTraversalSource(Graph(), TraversalStrategies());
    });

    test('V() generates g.V()', () {
      expect(g.V().toString(), 'g.V()');
    });

    test('V().hasLabel produces correct string', () {
      expect(g.V().hasLabel('person').toString(), "g.V().hasLabel('person')");
    });

    test('chained steps produce correct string', () {
      final t = g.V().out(['knows']).values(['name']);
      expect(t.toString(), "g.V().out('knows').values('name')");
    });

    test('nested traversal via __', () {
      final t = g.V().repeat(Anon.out(['knows'])).times(2);
      expect(t.toString(), contains("repeat(__.out('knows'))"));
    });

    test('has with P predicate', () {
      final t = g.V().has('age', P.gt(30));
      expect(t.toString(), contains("has('age',gt(30))"));
    });
  });

  group('GremlinLang.valueToGremlinLiteral', () {
    test('GShort serialises with S suffix', () {
      expect(GremlinLang.valueToGremlinLiteral(GShort(42)), '42S');
      expect(GremlinLang.valueToGremlinLiteral(GShort(-1)), '-1S');
    });

    test('GByte serialises with B suffix', () {
      expect(GremlinLang.valueToGremlinLiteral(GByte(5)), '5B');
      expect(GremlinLang.valueToGremlinLiteral(GByte(0)), '0B');
    });

    test('GInt serialises without suffix', () {
      expect(GremlinLang.valueToGremlinLiteral(GInt(10)), '10');
      expect(GremlinLang.valueToGremlinLiteral(GInt(-7)), '-7');
    });

    test('DateTime serialises as datetime(...) in UTC', () {
      final dt = DateTime.utc(2024, 6, 1, 12, 34, 56);
      final result = GremlinLang.valueToGremlinLiteral(dt);
      expect(result, 'datetime("2024-06-01T12:34:56.000Z")');
    });

    test('Uint8List serialises as Binary(base64)', () {
      final bytes = Uint8List.fromList([0x01, 0x02, 0x03]);
      expect(GremlinLang.valueToGremlinLiteral(bytes), 'Binary("AQID")');
    });

    test('empty Uint8List serialises as Binary("")', () {
      expect(GremlinLang.valueToGremlinLiteral(Uint8List(0)), 'Binary("")');
    });

    test('Set with one element serialises as {item}', () {
      expect(GremlinLang.valueToGremlinLiteral({1}), '{1}');
    });

    test('empty Set serialises as {}', () {
      expect(GremlinLang.valueToGremlinLiteral(<int>{}), '{}');
    });

    test('empty Map serialises as [:]', () {
      expect(GremlinLang.valueToGremlinLiteral(<String, dynamic>{}), '[:]');
    });
  });

  group('GDecimal', () {
    String render(GDecimal d) => GremlinLang.valueToGremlinLiteral(d);

    test('renders with the scale it was given', () {
      expect(render(GDecimal(2, BigInt.from(5))), '0.05M');
      expect(render(GDecimal(2, BigInt.from(-5))), '-0.05M');
      expect(render(GDecimal(2, BigInt.zero)), '0.00M');
      expect(render(GDecimal(0, BigInt.from(123))), '123M');
      expect(render(GDecimal(-2, BigInt.from(12))), '12E2M');
      expect(render(GDecimal(-2, BigInt.from(-12))), '-12E2M');
    });

    test('parse round-trips each decimal literal', () {
      for (final literal in [
        '123.45',
        '0.05',
        '-0.05',
        '0',
        '0.00',
        '123',
        '12E2',
        '-12E2',
      ]) {
        expect(render(GDecimal.parse(literal)), '${literal}M');
      }
    });

    test('parse sets scale and unscaled as Java BigDecimal does', () {
      final d = GDecimal.parse('1e-3');
      expect(d.scale, 3);
      expect(d.unscaled, BigInt.one);
      expect(render(d), '0.001M');
      expect(GDecimal.parse('+.5').scale, 1);
      expect(GDecimal.parse('1.').scale, 0);
    });

    test('parse throws FormatException for a malformed decimal', () {
      for (final source in ['', '1.2.3', '1e', 'abc']) {
        expect(
          () => GDecimal.parse(source),
          throwsFormatException,
          reason: source,
        );
      }
    });
  });

  group('GChar', () {
    String render(int codePoint) =>
        GremlinLang.valueToGremlinLiteral(GChar(codePoint));

    test('renders a char literal with Java escapes', () {
      expect(render(0x61), "'a'c");
      expect(render(0x27), r"'\''c");
      expect(render(0x5C), r"'\\'c");
      expect(render(0x0A), r"'\n'c");
      expect(render(0x0D), r"'\r'c");
      expect(render(0x09), r"'\t'c");
      expect(render(0x01), r"'\u0001'c");
      expect(render(0x7F), r"'\u007f'c");
      expect(render(0xE9), r"'\u00e9'c");
      expect(render(0xFFFF), r"'\uffff'c");
    });

    test('throws for a code point that is not one Java char', () {
      for (final codePoint in [0xD800, 0xDFFF, 0x1F600, -1, 0x10000]) {
        expect(() => render(codePoint), throwsArgumentError);
      }
    });

    test('a step with an invalid char leaves the traversal unchanged', () {
      final g = GraphTraversalSource(Graph(), TraversalStrategies());
      final t = g.inject(1);
      expect(() => t.is_(GChar(0x1F600)), throwsArgumentError);
      expect(t.toString(), 'g.inject(1)');
    });
  });

  group('Duration', () {
    String render(Duration d) => GremlinLang.valueToGremlinLiteral(d);

    test('renders seconds and nanos, with false when negative', () {
      expect(render(Duration.zero), 'Duration(0,0)');
      expect(render(Duration(seconds: 5)), 'Duration(5,0)');
      expect(render(Duration(microseconds: 1)), 'Duration(0,1000)');
      expect(
        render(Duration(milliseconds: -500)),
        'Duration(0,500000000,false)',
      );
      expect(
        render(Duration(milliseconds: -1500)),
        'Duration(1,500000000,false)',
      );
    });
  });

  group('Binary in a predicate', () {
    test('renders as Binary, not as a list of bytes', () {
      final bytes = Uint8List.fromList([1, 2, 3]);
      final g = GraphTraversalSource(Graph(), TraversalStrategies());
      expect(
        g.inject(bytes).is_(P.eq(bytes)).toString(),
        'g.inject(Binary("AQID")).is(eq(Binary("AQID")))',
      );
    });
  });

  group('Auth.basic', () {
    HttpRequest request() =>
        HttpRequest('POST', Uri.parse('http://h/gremlin'), {}, Uint8List(0));

    test('sets authorization to Basic base64(username:password)', () {
      final r = request();
      Auth.basic('alice', 'secret')(r);
      // 'alice:secret' → base64 → YWxpY2U6c2VjcmV0
      expect(r.headers['Authorization'], 'Basic YWxpY2U6c2VjcmV0');
    });

    test('a password may contain a colon', () {
      final r = request();
      Auth.basic('user@example.com', 'p:ss!')(r);
      expect(r.headers['authorization'], startsWith('Basic '));
    });

    test('a username containing a colon is an ArgumentError', () {
      expect(
        () => Auth.basic('a:b', 'p'),
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'username')),
      );
    });
  });
}
