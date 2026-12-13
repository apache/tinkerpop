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
import '../process/traversal_strategy.dart';
import '../structure/pdt.dart';
import 'connection.dart';
import 'request_message.dart';
import 'result_set.dart';

class RequestOptions {
  final String? traversalSource;
  final Map<String, dynamic>? parameters;
  final String? language;
  final int? timeoutMillis;
  final bool? bulkResults;
  final String? materializeProperties;
  final int? batchSize;
  final String? transactionId;

  const RequestOptions({
    this.traversalSource,
    this.parameters,
    this.language,
    this.timeoutMillis,
    this.bulkResults,
    this.materializeProperties,
    this.batchSize,
    this.transactionId,
  });

  /// The options for a request that submits [gremlinLang]. The keys
  /// `timeoutMillis`, `bulkResults`, `materializeProperties`, `batchSize` and
  /// `language` of its OptionsStrategy entries become request settings, a
  /// later strategy winning for a key that more than one sets; every other key
  /// is not sent. The parameters of [gremlinLang] are sent as the request's
  /// parameters.
  /// `bulkResults` defaults to `true` and `batchSize` to [defaultBatchSize].
  factory RequestOptions.fromGremlinLang(
    GremlinLang gremlinLang, {
    String? transactionId,
    int? defaultBatchSize,
  }) {
    int? timeoutMillis;
    bool? bulkResults;
    String? materializeProperties;
    int? batchSize = defaultBatchSize;
    String? language;

    for (final s in gremlinLang.getOptionsStrategies()) {
      for (final entry in s.configuration.entries) {
        switch (entry.key) {
          case 'timeoutMillis':
            timeoutMillis = asPlainInt(entry.value) as int?;
          case 'bulkResults':
            bulkResults = entry.value as bool?;
          case 'materializeProperties':
            materializeProperties = entry.value as String?;
          case 'batchSize':
            batchSize = asPlainInt(entry.value) as int?;
          case 'language':
            language = entry.value as String?;
        }
      }
    }

    return RequestOptions(
      parameters: gremlinLang.parameters.isEmpty
          ? null
          : Map.of(gremlinLang.parameters),
      language: language,
      timeoutMillis: timeoutMillis,
      bulkResults: bulkResults ?? true,
      materializeProperties: materializeProperties,
      batchSize: batchSize,
      transactionId: transactionId,
    );
  }
}

/// Builds the request that submits [message] with [requestOptions] and
/// [parameters]. [traversalSource] is used when [requestOptions] names none.
/// When both [RequestOptions.parameters] and [parameters] are given they are
/// merged, the value in [parameters] winning for a key present in both. A
/// parameter value of a type registered in [pdtRegistry] is sent as its PDT.
RequestMessage buildRequestMessage(
  String message,
  String traversalSource, {
  Map<String, dynamic>? parameters,
  RequestOptions? requestOptions,
  PdtRegistry? pdtRegistry,
}) {
  final builder = RequestMessage.build(
    message,
  ).addG(requestOptions?.traversalSource ?? traversalSource);

  if (requestOptions?.language != null) {
    builder.addLanguage(requestOptions!.language!);
  }
  if (requestOptions?.parameters != null) {
    builder.addParameters(requestOptions!.parameters!);
  }
  if (parameters != null) {
    builder.addParameters(parameters);
  }
  if (requestOptions?.materializeProperties != null) {
    builder.addMaterializeProperties(requestOptions!.materializeProperties!);
  }
  if (requestOptions?.timeoutMillis != null) {
    builder.addTimeoutMillis(requestOptions!.timeoutMillis!);
  }
  if (requestOptions?.bulkResults != null) {
    builder.addBulkResults(requestOptions!.bulkResults!);
  }
  if (requestOptions?.batchSize != null) {
    builder.addBatchSize(requestOptions!.batchSize!);
  }
  if (requestOptions?.transactionId != null) {
    builder.addTransactionId(requestOptions!.transactionId!);
  }

  return createRequestMessage(builder, pdtRegistry);
}

class Client {
  final Connection _connection;
  final ConnectionOptions options;

  Client(String url, [ConnectionOptions? options])
    : options = options ?? const ConnectionOptions(),
      _connection = Connection(url, options);

  bool get isOpen => _connection.isOpen;

  Future<void> open() => _connection.open();

  Future<ResultSet<dynamic>> submit(
    String message, {
    Map<String, dynamic>? parameters,
    RequestOptions? requestOptions,
  }) {
    return _connection.submit(
      buildRequestMessage(
        message,
        options.traversalSource,
        parameters: parameters,
        requestOptions: requestOptions,
        pdtRegistry: options.pdtRegistry,
      ),
    );
  }

  Stream<dynamic> stream(
    String message, {
    Map<String, dynamic>? parameters,
    RequestOptions? requestOptions,
  }) {
    return _connection.stream(
      buildRequestMessage(
        message,
        options.traversalSource,
        parameters: parameters,
        requestOptions: requestOptions,
        pdtRegistry: options.pdtRegistry,
      ),
    );
  }

  Future<void> close() => _connection.close();
}
