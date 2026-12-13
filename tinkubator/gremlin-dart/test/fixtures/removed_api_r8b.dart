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

// Uses each name the barrel no longer exports. This file is excluded from
// package analysis; api_test.dart analyzes it and expects exactly one error on
// each line marked "removed".

import 'package:gremlin_dart/gremlin_dart.dart';

void internalNames(Object? value) {
  print(asPlainInt(value)); // removed
  print(strategyNameOf(value)); // removed
  print(value is RemoteConnectionBase); // removed
  print(value is TransactionCapableRemoteConnectionBase); // removed
  print(DataType.int); // removed
  print(GraphBinaryReader()); // removed
  print(GraphBinaryWriter()); // removed
  print(HostEntry('http://localhost:8182/gremlin')); // removed
  print(value is LoadBalancingStrategy); // removed
  print(RoundRobin()); // removed
  print(Connection('http://localhost:8182/gremlin')); // removed
  print(Cluster.build().loadBalancingStrategy); // removed
}
