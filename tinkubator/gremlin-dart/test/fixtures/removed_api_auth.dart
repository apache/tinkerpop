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

// Uses each authentication name that was removed or no longer exported,
// without an alias. This file is excluded from package analysis;
// interceptor_test.dart analyzes it and expects exactly one error on each line
// marked "removed".

import 'package:gremlin_dart/gremlin_dart.dart';

void removedNames(Object value) {
  print(value is AuthOptions); // removed
  print(value is BasicAuth); // removed
  print(value is SigV4Auth); // removed
  print(value is SigV4Signer); // removed
  print(value is SigV4Interceptor); // removed
  Cluster.build().auth(BasicAuth(username: 'u', password: 'p')); // removed
}
