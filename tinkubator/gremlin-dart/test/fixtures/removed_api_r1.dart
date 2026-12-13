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

// Uses each request name that was renamed without an alias. This file is
// excluded from package analysis; graph_binary_test.dart analyzes it and
// expects exactly one error on each line marked "removed".

import 'package:gremlin_dart/gremlin_dart.dart';

Future<void> removedNames(RequestMessage message, Client client) async {
  print(message.bindings); // removed
  print(message.timeoutMs); // removed
  RequestMessage.build('g.V(x)').addBinding('x', 1); // removed
  RequestMessage.build('g.V(x)').addBindings({'x': 1}); // removed
  print(RequestOptions(bindings: {'x': 1})); // removed
  print(RequestOptions(evaluationTimeout: 500)); // removed
  await client.submit('g.V(x)', bindings: {'x': 1}); // removed
  await client.stream('g.V(x)', bindings: {'x': 1}).toList(); // removed
}
