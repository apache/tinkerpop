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

// Uses only the public library, as a user's own connection would.
import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';

/// A user-written connection that records what it is sent.
class _UserConnection extends RemoteConnection {
  final submitted = <String>[];

  _UserConnection() : super('http://localhost/gremlin');

  @override
  Future<RemoteTraversal> submit(GremlinLang gremlinLang) async {
    submitted.add(gremlinLang.getGremlin());
    return RemoteTraversal(const Stream<dynamic>.empty());
  }

  @override
  Future<void> open() async {}

  @override
  bool get isOpen => true;

  @override
  Future<void> close() async {}
}

/// A user-written connection that supports transactions.
class _UserTxConnection extends _UserConnection {
  final transaction = Transaction(
    DriverRemoteConnection('http://localhost/gremlin'),
  );
  final sources = <String?>[];

  @override
  Transaction tx([String? traversalSource]) {
    sources.add(traversalSource);
    return transaction;
  }
}

void main() {
  group('a user-written RemoteConnection', () {
    test('runs the traversals of a source from with_()', () async {
      final connection = _UserConnection();
      final g = traversal().with_(connection);

      expect(await g.V().toList(), isEmpty);
      expect(connection.submitted, ['g.V()']);
    });

    test('throws an UnsupportedError from tx() by default', () {
      final g = traversal().with_(_UserConnection());

      expect(g.tx, throwsUnsupportedError);
    });

    test('fails executeInTx() with the UnsupportedError of tx()', () async {
      final g = traversal().with_(_UserConnection());
      var ran = false;

      await expectLater(
        g.executeInTx((gtx) => ran = true),
        throwsUnsupportedError,
      );
      expect(ran, isFalse);
    });

    test('gives its own transaction when it overrides tx()', () {
      final connection = _UserTxConnection();
      final g = traversal().with_(connection);

      expect(g.tx(), same(connection.transaction));
      expect(connection.sources, [null]);
    });
  });
}
