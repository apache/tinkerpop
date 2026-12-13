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

// Builds each element with the positional label arguments that were removed
// without an alias, then with the named labels that replace them. This file is
// excluded from package analysis; graph_binary_test.dart analyzes it and
// expects errors on each line marked "removed" and on no other line.

import 'package:gremlin_dart/gremlin_dart.dart';

void removedShapes(Vertex v, Vertex w) {
  print(Vertex(1, 'a')); // removed
  print(Edge(1, v, 'e', w)); // removed
  print(VertexProperty(1, 'k', 'v', const [])); // removed
}

void newShapes(Vertex v, Vertex w) {
  print(Vertex(1, labels: ['a']));
  print(Vertex(1, labels: ['a', 'b'], properties: const []));
  print(Edge(1, v, w, labels: ['e']));
  print(VertexProperty(1, 'k', 'v'));
  print(VertexProperty(1, 'k', 'v', properties: const []));
}
