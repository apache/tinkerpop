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

// A Domain Specific Language for the "modern" toy graph, built from Dart
// extension methods. Run it against a Gremlin Server that serves the modern
// graph as `g`:
//
//   GREMLIN_SERVER_URL=http://localhost:8182/gremlin dart run example/dsl.dart

// The example prints what its queries return.
// ignore_for_file: avoid_print

import 'dart:io';

import 'package:gremlin_dart/gremlin_dart.dart';

/// Start steps of the social DSL.
extension SocialTraversalSourceDsl on GraphTraversalSource {
  /// The person vertices, or only those whose name is one of [names].
  GraphTraversal persons([List<String> names = const []]) {
    final traversal = V().hasLabel('person');
    return names.isEmpty ? traversal : traversal.has('name', P.within(names));
  }
}

/// Steps of the social DSL, available on every traversal.
extension SocialTraversalDsl on GraphTraversal {
  /// The person named [personName] whom the current person knows.
  GraphTraversal knows(String personName) =>
      out('knows').hasLabel('person').has('name', personName);

  /// The age of the youngest person the current person knows.
  GraphTraversal youngestFriendsAge() =>
      out('knows').hasLabel('person').values('age').min();

  /// Keeps the current person if they created at least [number] things.
  GraphTraversal createdAtLeast(int number) =>
      outE('created').count().is_(P.gte(number));
}

/// Spawns anonymous traversals that start with a social DSL step, as [Anon]
/// does for the standard steps.
class Social {
  Social._();

  static GraphTraversal _start() => GraphTraversal(null, null, GremlinLang());

  static GraphTraversal knows(String personName) => _start().knows(personName);

  static GraphTraversal youngestFriendsAge() => _start().youngestFriendsAge();

  static GraphTraversal createdAtLeast(int number) =>
      _start().createdAtLeast(number);
}

Future<void> main() async {
  final url =
      Platform.environment['GREMLIN_SERVER_URL'] ??
      'http://localhost:8182/gremlin';
  final conn = DriverRemoteConnection(url);
  final g = traversal().with_(conn);

  final friend = await g.persons(['marko']).knows('josh').toList();
  print('marko knows josh: $friend');

  final age = await g.persons(['marko']).youngestFriendsAge().next();
  print('Age of the youngest person marko knows: $age');

  final creators = await g
      .persons()
      .where(Social.createdAtLeast(2))
      .values('name')
      .toList<String>();
  print('People who created at least 2 things: $creators');

  await conn.close();
}
