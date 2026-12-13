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

// Uses each exception and connection setting name that was removed without an
// alias. This file is excluded from package analysis;
// connection_options_test.dart analyzes it and expects exactly one error on
// each line marked "removed".

import 'package:gremlin_dart/gremlin_dart.dart';

void removedNames(Object error) {
  print(error is ResponseError); // removed
  print(ConnectionOptions(receiveTimeout: Duration(seconds: 30))); // removed
  print(ConnectionOptions(maxConnectionsPerHost: 8)); // removed
  print(ConnectionOptions(httpClientAdapter: null)); // removed
}
