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

import 'package:gremlin_dart/src/process/anonymous_traversal.dart';
import 'package:gremlin_dart/src/process/graph_traversal.dart';
import 'package:gremlin_dart/src/process/traversal_strategy.dart';
import 'package:gremlin_dart/src/structure/graph.dart';

void main() {
  final g = GraphTraversalSource(Graph(), TraversalStrategies());

  String render(GraphTraversal t) => t.gremlinLang.getGremlin();

  group('GraphTraversal steps mutate in place', () {
    test('a step changes the traversal it is called on', () {
      final t = g.V();
      t.has('name', 'marko');
      expect(render(t), "g.V().has('name','marko')");
    });

    test('a step returns the same traversal', () {
      final t = g.V();
      expect(identical(t.out(), t), isTrue);
    });

    test('a clone extended differently leaves the original unchanged', () {
      final t = g.V().has('name', 'marko');
      final c = t.clone().out('knows');
      expect(identical(c, t), isFalse);
      expect(render(c), "g.V().has('name','marko').out('knows')");
      expect(render(t), "g.V().has('name','marko')");
      t.in_('created');
      expect(render(t), "g.V().has('name','marko').in('created')");
      expect(render(c), "g.V().has('name','marko').out('knows')");
    });

    test(
      'a step with an unsupported argument leaves the rendering unchanged',
      () {
        final t = g.V().has('name', 'marko');
        expect(() => t.has('age', Object()), throwsArgumentError);
        expect(render(t), "g.V().has('name','marko')");
      },
    );

    test('a step after toList() throws StateError', () async {
      final t = g.V();
      await t.toList();
      expect(
        () => t.out(),
        throwsA(
          isA<StateError>().having(
            (e) => e.message,
            'message',
            'The traversal has already been submitted; use clone() to build '
                'another',
          ),
        ),
      );
      expect(render(t), 'g.V()');
      expect(render(t.clone().out()), 'g.V().out()');
    });

    test('g.V() twice gives two independent traversals', () {
      final a = g.V();
      final b = g.V();
      expect(identical(a, b), isFalse);
      a.out();
      expect(render(a), 'g.V().out()');
      expect(render(b), 'g.V()');
    });

    test('Anon.out() twice gives two independent traversals', () {
      final a = Anon.out();
      final b = Anon.out();
      expect(identical(a, b), isFalse);
      a.in_();
      expect(a.gremlinLang.getGremlin('__'), '__.out().in()');
      expect(b.gremlinLang.getGremlin('__'), '__.out()');
    });
  });
}
