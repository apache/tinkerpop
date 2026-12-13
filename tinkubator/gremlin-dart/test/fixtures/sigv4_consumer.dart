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

// Uses Auth.sigv4 through the package barrel only, with the static provider
// and with a provider declared here. This file is excluded from package
// analysis; interceptor_test.dart analyzes it and expects no issues.

import 'package:gremlin_dart/gremlin_dart.dart';

class VaultCredentialsProvider implements AwsCredentialsProvider {
  @override
  Future<AwsCredentials> resolve() async =>
      const AwsCredentials(accessKeyId: 'vault', secretAccessKey: 'secret');
}

List<ConnectionOptions> sigv4Options() => [
  ConnectionOptions(
    auth: Auth.sigv4(
      region: 'service-region-1',
      service: 'service-name',
      credentials: StaticCredentialsProvider(
        AwsCredentials(accessKeyId: 'a', secretAccessKey: 'b'),
      ),
    ),
  ),
  ConnectionOptions(
    auth: Auth.sigv4(
      region: 'service-region-1',
      service: 'service-name',
      credentials: VaultCredentialsProvider(),
    ),
  ),
];
