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

import '../process/gremlin_lang.dart';
import '../process/traversal.dart';
import 'transaction.dart';

/// A connection that sends traversals to a remote graph, for
/// `traversal().with_()`.
///
/// Extend it to send traversals some other way. Override [tx] to support
/// transactions.
abstract class RemoteConnection {
  final String url;

  RemoteConnection(this.url);

  Future<void> open();

  bool get isOpen;

  Future<RemoteTraversal> submit(GremlinLang gremlinLang);

  /// A new [Transaction] on [traversalSource], or the connection's own
  /// traversal source when it is null.
  ///
  /// Throws an [UnsupportedError] unless the connection overrides it, as
  /// Java's `RemoteConnection.tx()` does.
  Transaction tx([String? traversalSource]) =>
      throw UnsupportedError('$runtimeType does not support transactions');

  Future<void> close();
}
