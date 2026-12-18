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
import '../structure/pdt.dart';

class RequestMessage {
  final String gremlin;
  final String language;
  final int? timeoutMillis;
  final String? parameters;
  final String? g;
  final String? transactionId;
  final String? materializeProperties;
  final bool? bulkResults;
  final int? batchSize;
  final Map<String, dynamic> fields;

  static const _matTokens = 'tokens';
  static const _matAll = 'all';

  const RequestMessage._({
    required this.gremlin,
    required this.language,
    this.timeoutMillis,
    this.parameters,
    this.g,
    this.transactionId,
    this.materializeProperties,
    this.bulkResults,
    this.batchSize,
    this.fields = const {},
  });

  static RequestMessageBuilder build(String gremlin) =>
      RequestMessageBuilder._(gremlin);

  Map<String, dynamic> toJson() {
    final m = <String, dynamic>{'gremlin': gremlin, 'language': language};
    if (parameters != null) m['parameters'] = parameters;
    if (g != null) m['g'] = g;
    if (transactionId != null) m['transactionId'] = transactionId;
    if (materializeProperties != null) {
      m['materializeProperties'] = materializeProperties;
    }
    if (timeoutMillis != null) m['timeoutMillis'] = timeoutMillis;
    if (bulkResults != null) m['bulkResults'] = bulkResults;
    if (batchSize != null) m['batchSize'] = batchSize;
    m.addAll(fields);
    return m;
  }
}

class RequestMessageBuilder {
  final String _gremlin;
  String _language = 'gremlin-lang';
  int? _timeoutMillis;
  final Map<String, Object?> _parameters = {};
  String? _g;
  String? _transactionId;
  String? _materializeProperties;
  bool? _bulkResults;
  int? _batchSize;
  final Map<String, dynamic> _fields = {};

  RequestMessageBuilder._(this._gremlin);

  RequestMessageBuilder addLanguage(String language) {
    _language = language;
    return this;
  }

  RequestMessageBuilder addParameter(String key, Object? value) {
    _parameters[key] = value;
    return this;
  }

  RequestMessageBuilder addParameters(Map<String, Object?> parameters) {
    _parameters.addAll(parameters);
    return this;
  }

  RequestMessageBuilder addG(String g) {
    _g = g;
    return this;
  }

  RequestMessageBuilder addTransactionId(String transactionId) {
    if (transactionId.isEmpty) {
      throw ArgumentError('transactionId cannot be empty');
    }
    _transactionId = transactionId;
    return this;
  }

  RequestMessageBuilder addMaterializeProperties(String value) {
    if (value != RequestMessage._matTokens && value != RequestMessage._matAll) {
      throw ArgumentError('materializeProperties must be "tokens" or "all"');
    }
    _materializeProperties = value;
    return this;
  }

  RequestMessageBuilder addTimeoutMillis(int timeout) {
    if (timeout < 0) throw ArgumentError('timeout cannot be negative');
    _timeoutMillis = timeout;
    return this;
  }

  RequestMessageBuilder addBulkResults(bool bulking) {
    _bulkResults = bulking;
    return this;
  }

  RequestMessageBuilder addBatchSize(int batchSize) {
    _batchSize = batchSize;
    return this;
  }

  RequestMessageBuilder addField(String key, dynamic value) {
    _fields[key] = value;
    return this;
  }

  RequestMessage create() => createRequestMessage(this, null);
}

/// Builds the request of [builder], rendering its parameters with
/// [pdtRegistry] so that a value of a registered type is sent as the PDT its
/// adapter gives. Not exported: [Client] calls it with its connection's
/// registry.
RequestMessage createRequestMessage(
  RequestMessageBuilder builder,
  PdtRegistry? pdtRegistry,
) => builder._create(pdtRegistry);

extension on RequestMessageBuilder {
  RequestMessage _create(PdtRegistry? pdtRegistry) {
    final String? parameters = _parameters.isNotEmpty
        ? GremlinLang.valueToGremlinLiteral(
            Map.unmodifiable(_parameters),
            pdtRegistry,
          )
        : null;
    return RequestMessage._(
      gremlin: _gremlin,
      language: _language,
      timeoutMillis: _timeoutMillis,
      parameters: parameters,
      g: _g,
      transactionId: _transactionId,
      materializeProperties: _materializeProperties,
      bulkResults: _bulkResults,
      batchSize: _batchSize,
      fields: Map.unmodifiable(_fields),
    );
  }
}
