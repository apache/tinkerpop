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

// Calls each connection-level commit and rollback that was removed without an
// alias. This file is excluded from package analysis; transaction_test.dart
// analyzes it and expects exactly one error on each line marked "removed".

import 'package:gremlin_dart/gremlin_dart.dart';

Future<void> removedMethods(
  RemoteConnection remote,
  DriverRemoteConnection driver,
  ClusterRemoteConnection cluster,
) async {
  await remote.commit(); // removed
  await remote.rollback(); // removed
  await driver.commit(); // removed
  await driver.rollback(); // removed
  await cluster.commit(); // removed
  await cluster.rollback(); // removed
}
