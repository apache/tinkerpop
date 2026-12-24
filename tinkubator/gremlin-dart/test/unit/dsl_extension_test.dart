// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';

import '../../example/dsl.dart';

void main() {
  final g = GraphTraversalSource(Graph(), TraversalStrategies());

  String gremlin(GraphTraversal t) => t.gremlinLang.getGremlin();
  String anon(GraphTraversal t) => t.gremlinLang.getGremlin('__');

  group('the extension on GraphTraversalSource', () {
    test('persons() starts from every person vertex', () {
      expect(gremlin(g.persons()), "g.V().hasLabel('person')");
    });

    test('persons(names) keeps only the named people', () {
      expect(
        gremlin(g.persons(['marko', 'josh'])),
        "g.V().hasLabel('person').has('name',within(['marko','josh']))",
      );
    });
  });

  group('the extension on GraphTraversal', () {
    test('knows() adds its steps after the steps before it', () {
      expect(
        gremlin(g.persons(['marko']).knows('josh')),
        "g.V().hasLabel('person').has('name',within(['marko']))"
        ".out('knows').hasLabel('person').has('name','josh')",
      );
    });

    test('DSL steps chain with each other and with standard steps', () {
      expect(
        gremlin(g.V().knows('josh').youngestFriendsAge()),
        "g.V().out('knows').hasLabel('person').has('name','josh')"
        ".out('knows').hasLabel('person').values('age').min()",
      );
    });
  });

  group('the class of anonymous DSL statics', () {
    test('each static spawns an anonymous traversal', () {
      expect(
        anon(Social.knows('josh')),
        "__.out('knows').hasLabel('person').has('name','josh')",
      );
      expect(
        anon(Social.youngestFriendsAge()),
        "__.out('knows').hasLabel('person').values('age').min()",
      );
      expect(
        anon(Social.createdAtLeast(2)),
        "__.outE('created').count().is(gte(2))",
      );
    });

    test('a spawned traversal nests in a standard step', () {
      expect(
        gremlin(g.persons().where(Social.createdAtLeast(2)).values('name')),
        "g.V().hasLabel('person')"
        ".where(__.outE('created').count().is(gte(2))).values('name')",
      );
    });
  });
}
