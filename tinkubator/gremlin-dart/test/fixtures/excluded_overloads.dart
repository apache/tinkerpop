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

// One call per permanently excluded Java overload whose shape Dart's types
// reject (exclusions.tsv), and one for the aggregate(Scope, String) form the
// grammar rejects. This file is excluded from package analysis;
// render_corpus_test.dart analyzes it and expects an error on each line
// marked "rejected" and on no other line. A line marked "accepted until <change>" is a shape
// today's dynamic parameter still accepts: it must analyze without error
// until that change types the parameter, which then marks it "rejected".
// A Java lambda is written as a Dart closure.

import 'package:gremlin_dart/gremlin_dart.dart';

void excludedOverloads(GraphTraversalSource g) {
  // GraphTraversalSource.withComputer(Class<? extends GraphComputer>)
  g.withComputer(Object); // rejected
  // GraphTraversalSource.withSack(A, UnaryOperator<A>, BinaryOperator<A>)
  g.withSack(1, (x) => x, (a, b) => a); // rejected
  // GraphTraversalSource.withSack(Supplier<A>, UnaryOperator<A>, BinaryOperator<A>)
  g.withSack(() => 1, (x) => x, (a, b) => a); // rejected
  // aggregate(Scope, String): Java has no such overload and the grammar
  // rejects it; aggregate takes one key
  g.V().aggregate(scope.local, 'a'); // rejected
  // GraphTraversal.branch(Function<Traverser<E>, M>)
  g.V().branch((x) => x); // rejected
  // GraphTraversal.flatMap(Function<Traverser<E>, Iterator<E2>>)
  g.V().flatMap((x) => x); // rejected
  // GraphTraversal.map(Function<Traverser<E>, E2>)
  g.V().map((x) => x); // rejected
  // GraphTraversal.sideEffect(Consumer<Traverser<E>>)
  g.V().sideEffect((x) => x); // rejected
  // __.branch(Function<Traverser<A>, M>)
  Anon.branch((x) => x); // rejected
  // __.flatMap(Function<Traverser<A>, Iterator<B>>)
  Anon.flatMap((x) => x); // rejected
  // __.map(Function<Traverser<A>, B>)
  Anon.map((x) => x); // rejected
  // __.sideEffect(Consumer<Traverser<A>>)
  Anon.sideEffect((x) => x); // rejected
}
