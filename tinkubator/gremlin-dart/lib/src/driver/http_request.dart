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

import 'dart:async';
import 'dart:collection';
import 'dart:typed_data';

import '../structure/io/graph_binary/graph_binary_writer.dart';
import 'request_message.dart';

/// A function that sees, and may change, every request before it is sent.
///
/// Set through `ConnectionOptions.interceptors` (run in list order) and
/// `ConnectionOptions.auth` (run last). An exception it throws reaches the
/// caller unchanged and nothing is sent.
typedef RequestInterceptor = FutureOr<void> Function(HttpRequest request);

/// An HTTP request as the interceptors see it.
///
/// Interceptors may replace [method], [uri] and [body] and edit [headers].
/// Header names are case-insensitive: they are stored in lower case, and a
/// write whose name differs only in case from an existing header replaces
/// its value.
class HttpRequest {
  /// The HTTP method, `POST` unless an interceptor changes it.
  String method;

  /// The URI the request is sent to.
  Uri uri;

  /// The request headers, keyed by lower-case name in first-insertion order.
  final Map<String, String> headers;

  /// The body: the [RequestMessage] the driver built, or the bytes to send
  /// once [serializeBody] or an interceptor has replaced it with a
  /// [Uint8List].
  Object body;

  HttpRequest(this.method, this.uri, Map<String, String> headers, this.body)
    : headers = _CaseInsensitiveHeaders()..addAll(headers);

  /// Returns the body as bytes.
  ///
  /// A [RequestMessage] body is written as GraphBinary and [body] is replaced
  /// with the bytes, so a second call returns the same object. A [Uint8List]
  /// body is returned unchanged. Any other body throws an [ArgumentError].
  /// [headers] are not changed.
  Uint8List serializeBody() {
    final current = body;
    if (current is Uint8List) return current;
    if (current is RequestMessage) {
      final bytes = (_bodyWriters[this] ?? GraphBinaryWriter()).writeRequest(
        current,
      );
      body = bytes;
      return bytes;
    }
    throw ArgumentError.value(
      current.runtimeType,
      'body',
      'must be a RequestMessage or a Uint8List',
    );
  }
}

// The writer serializeBody uses for a request, when it is not the default.
final Expando<GraphBinaryWriter> _bodyWriters = Expando('body writer');

/// Makes [request] write a [RequestMessage] body with [writer], so its values
/// go through the writer's PDT adapters. Internal to the package; the barrel
/// does not export it.
void useBodyWriter(HttpRequest request, GraphBinaryWriter writer) {
  _bodyWriters[request] = writer;
}

/// Header map that lower-cases every name on write and on lookup.
class _CaseInsensitiveHeaders extends MapBase<String, String> {
  final Map<String, String> _entries = <String, String>{};

  @override
  String? operator [](Object? key) =>
      key is String ? _entries[key.toLowerCase()] : null;

  @override
  void operator []=(String key, String value) {
    _entries[key.toLowerCase()] = value;
  }

  @override
  bool containsKey(Object? key) =>
      key is String && _entries.containsKey(key.toLowerCase());

  @override
  String? remove(Object? key) =>
      key is String ? _entries.remove(key.toLowerCase()) : null;

  @override
  String putIfAbsent(String key, String Function() ifAbsent) =>
      _entries.putIfAbsent(key.toLowerCase(), ifAbsent);

  @override
  String update(
    String key,
    String Function(String value) update, {
    String Function()? ifAbsent,
  }) => _entries.update(key.toLowerCase(), update, ifAbsent: ifAbsent);

  @override
  Iterable<String> get keys => _entries.keys;

  @override
  int get length => _entries.length;

  @override
  void clear() => _entries.clear();
}
