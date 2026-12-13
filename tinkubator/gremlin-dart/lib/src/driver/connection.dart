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
import 'dart:convert';
import 'dart:io' show Platform;
import 'dart:typed_data';

import 'package:meta/meta.dart';

import '../structure/io/graph_binary/graph_binary_reader.dart';
import '../structure/io/graph_binary/graph_binary_writer.dart';
import '../structure/pdt.dart';
import '../version.dart';
import 'http_request.dart';
import 'http_sender.dart';
import 'options_validation.dart';
import 'read_limits.dart';
import 'request_message.dart';
import 'response_body.dart';
import 'response_error.dart';
import 'result_set.dart';

// ---------------------------------------------------------------------------
// SslOptions
// ---------------------------------------------------------------------------

/// TLS/SSL configuration for a [Connection].
///
/// Pass bytes (in-memory PEM) or a file path for each credential, not both.
/// A client certificate needs a private key and the other way round,
/// [privateKeyPassword] needs a private key, and
/// [skipCertificateVerification] cannot be combined with trusted
/// certificates. A connection given settings that break these rules throws an
/// [ArgumentError] naming the fields.
///
/// ```dart
/// // Self-signed server cert — skip verification (dev only!)
/// SslOptions(skipCertificateVerification: true)
///
/// // Trust a private CA
/// SslOptions(trustedCertificates: File('ca.pem').readAsBytesSync())
///
/// // Mutual TLS
/// SslOptions(
///   clientCertificate: File('client.pem').readAsBytesSync(),
///   privateKey:        File('client.key').readAsBytesSync(),
///   privateKeyPassword: 'secret',
/// )
/// ```
class SslOptions {
  /// Skip TLS certificate verification entirely.  **For testing only.**
  final bool skipCertificateVerification;

  /// PEM-encoded trusted CA certificate(s) — bytes.
  final Uint8List? trustedCertificates;

  /// Path to PEM-encoded trusted CA certificate(s) file.
  final String? trustedCertificatesPath;

  /// PEM-encoded client certificate chain (bytes) — for mutual TLS.
  final Uint8List? clientCertificate;

  /// Path to PEM-encoded client certificate chain file.
  final String? clientCertificatePath;

  /// PEM-encoded private key (bytes) — for mutual TLS.
  final Uint8List? privateKey;

  /// Path to PEM-encoded private key file.
  final String? privateKeyPath;

  /// Password for the private key (if encrypted).
  final String? privateKeyPassword;

  const SslOptions({
    this.skipCertificateVerification = false,
    this.trustedCertificates,
    this.trustedCertificatesPath,
    this.clientCertificate,
    this.clientCertificatePath,
    this.privateKey,
    this.privateKeyPath,
    this.privateKeyPassword,
  });
}

/// How a response body may be compressed on the wire.
enum Compression {
  /// Asks the server for a deflate-compressed response
  /// (`Accept-Encoding: deflate`) and inflates it.
  deflate,

  /// Asks for an uncompressed response.
  none,
}

class ConnectionOptions {
  /// Sends a `User-Agent` header naming the driver, the Dart version, the
  /// operating system and the CPU architecture.
  final bool enableUserAgentOnConnect;

  /// Whether responses are requested deflate-compressed.
  final Compression compression;
  final Map<String, String> headers;
  final String traversalSource;

  /// Authenticates each request, for example `Auth.basic` or `Auth.sigv4`.
  /// It runs after [interceptors], so it sees their changes.
  final RequestInterceptor? auth;

  /// Run in list order on every request before [auth] and the send.
  final List<RequestInterceptor> interceptors;

  /// Time allowed to open a TCP connection, including the TLS handshake.
  final Duration connectTimeout;

  /// Longest time to wait for the next bytes of a response, or null for no
  /// limit.
  final Duration? readTimeout;

  /// Time an unused pooled connection stays open.
  final Duration idleTimeout;

  /// Most connections open to one host at a time.
  final int maxConnections;
  final SslOptions? ssl;

  /// Bounds on the size and shape of each GraphBinary response.
  final GraphBinaryReadLimits readLimits;

  /// Adapters that read and write provider-defined types as Dart types, or
  /// null to read them as [CompositePdt] and [PrimitivePdt].
  final PdtRegistry? pdtRegistry;

  const ConnectionOptions({
    this.enableUserAgentOnConnect = true,
    this.compression = Compression.deflate,
    this.headers = const {},
    this.traversalSource = 'g',
    this.auth,
    this.interceptors = const [],
    this.connectTimeout = const Duration(seconds: 5),
    this.readTimeout,
    this.idleTimeout = const Duration(seconds: 180),
    this.maxConnections = 128,
    this.ssl,
    this.readLimits = const GraphBinaryReadLimits(),
    this.pdtRegistry,
  });

  ConnectionOptions copyWith({
    bool? enableUserAgentOnConnect,
    Compression? compression,
    Map<String, String>? headers,
    String? traversalSource,
    RequestInterceptor? auth,
    List<RequestInterceptor>? interceptors,
    Duration? connectTimeout,
    Duration? readTimeout,
    Duration? idleTimeout,
    int? maxConnections,
    SslOptions? ssl,
    GraphBinaryReadLimits? readLimits,
    PdtRegistry? pdtRegistry,
  }) => ConnectionOptions(
    enableUserAgentOnConnect:
        enableUserAgentOnConnect ?? this.enableUserAgentOnConnect,
    compression: compression ?? this.compression,
    headers: headers ?? this.headers,
    traversalSource: traversalSource ?? this.traversalSource,
    auth: auth ?? this.auth,
    interceptors: interceptors ?? this.interceptors,
    connectTimeout: connectTimeout ?? this.connectTimeout,
    readTimeout: readTimeout ?? this.readTimeout,
    idleTimeout: idleTimeout ?? this.idleTimeout,
    maxConnections: maxConnections ?? this.maxConnections,
    ssl: ssl ?? this.ssl,
    readLimits: readLimits ?? this.readLimits,
    pdtRegistry: pdtRegistry ?? this.pdtRegistry,
  );
}

class Connection {
  static const String transactionIdHeader = 'X-Transaction-Id';
  static const String _transactionIdHeaderLower = 'x-transaction-id';

  final String url;
  final Uri _uri;
  final ConnectionOptions options;
  final GraphBinaryReader _reader;
  final GraphBinaryWriter _writer;
  final HttpSender _sender;

  bool isOpen = true;

  /// Throws an [ArgumentError] naming the field when [url] is not an absolute
  /// `http` or `https` URI with a host and no fragment, or when [options]
  /// holds an invalid setting.
  Connection(this.url, [ConnectionOptions? options])
    : _uri = validateConnectionUrl(url),
      options = _validated(options ?? const ConnectionOptions()),
      _reader = GraphBinaryReader(
        (options ?? const ConnectionOptions()).readLimits,
        options?.pdtRegistry,
      ),
      _writer = GraphBinaryWriter(options?.pdtRegistry),
      _sender = _newSender(options ?? const ConnectionOptions());

  static HttpSender _newSender(ConnectionOptions options) => HttpSender(
    connectTimeout: options.connectTimeout,
    readTimeout: options.readTimeout,
    idleTimeout: options.idleTimeout,
    maxConnections: options.maxConnections,
    ssl: options.ssl,
  );

  /// The largest number of bytes a response's queue held so far: never more
  /// than [GraphBinaryReadLimits.maxResponseBytes] or 1 MiB.
  @visibleForTesting
  int get largestResponseBuffer => _largestQueued;
  int _largestQueued = 0;

  /// The body of the last response read, for tests.
  @visibleForTesting
  ResponseBody? lastResponseBody;

  static ConnectionOptions _validated(ConnectionOptions options) {
    validateConnectionOptions(options);
    return options;
  }

  Future<void> open() async {}

  /// Sends [request] and returns all of its results, a result with bulk b
  /// included b times.
  Future<ResultSet<dynamic>> submit(RequestMessage request) async {
    final attributes = <String, dynamic>{};
    final items = await _results(
      request,
      perResult: false,
      attributes: attributes,
    ).toList();
    return ResultSet<dynamic>(items, attributes);
  }

  /// Sends [request] and yields each result as soon as it is decoded, a
  /// result of a bulked response as a [Traverser] with its bulk.
  ///
  /// When the status after the results is a failure, the results already
  /// yielded stay delivered and the stream ends with a [ResponseException].
  /// Cancelling the subscription before the end of the response destroys
  /// the socket it arrives on.
  Stream<dynamic> stream(RequestMessage request) =>
      _results(request, perResult: true);

  // Builds the request, runs the interceptors and then auth, checking the
  // request after each, and sends it. A failed check sends nothing.
  Future<HttpSenderResponse> _makeHttpRequest(RequestMessage message) async {
    if (!isOpen) throw StateError('Connection to $url is closed');
    final reqHeaders = <String, String>{
      'content-type': _writer.mimeType,
      'accept': _reader.mimeType,
    };
    if (options.compression == Compression.deflate) {
      reqHeaders['accept-encoding'] = 'deflate';
    }
    if (options.enableUserAgentOnConnect) {
      reqHeaders['user-agent'] = userAgent;
    }
    final request = HttpRequest('POST', _uri, reqHeaders, message);
    useBodyWriter(request, _writer);
    request.headers.addAll(options.headers);
    if (message.transactionId != null) {
      request.headers[_transactionIdHeaderLower] = message.transactionId!;
    }

    for (final interceptor in options.interceptors) {
      await interceptor(request);
    }
    validateHttpRequest(request);
    final auth = options.auth;
    if (auth != null) await auth(request);
    validateHttpRequest(request);
    final body = request.serializeBody();

    return _sender.send(request.method, request.uri, request.headers, body);
  }

  // Sends [request] and reads the results of its response as the body
  // arrives; [perResult] chooses how maxDecodedValues counts and whether
  // bulked results are yielded as Traversers. The transaction id the server
  // returns goes in [attributes]. A body that cannot be decoded or goes past
  // a read limit fails with a FormatException, and the socket it came on is
  // closed, not reused.
  Stream<dynamic> _results(
    RequestMessage request, {
    required bool perResult,
    Map<String, dynamic>? attributes,
  }) async* {
    final response = await _makeHttpRequest(request);
    if (response.headers[_transactionIdHeaderLower] case final id?) {
      attributes?['transactionId'] = id;
    }
    final body = ResponseBody(
      response.body,
      deflate: response.deflated,
      maxResponseBytes: options.readLimits.maxResponseBytes,
      onAbort: response.abort,
    );
    lastResponseBody = body;
    var finished = false;
    try {
      if (response.statusCode < 200 || response.statusCode >= 300) {
        final bytes = await body.readAll();
        finished = true;
        await _throwResponseException(
          response.statusCode,
          response.headers['content-type'],
          bytes,
          'HTTP ${response.statusCode}',
        );
      }
      // A 2xx response always carries at least the GraphBinary header and the
      // status, so an empty body means the response was cut short.
      if (!await body.fill(1)) {
        await body.finish();
        finished = true;
        throw ConnectionException(
          _uri,
          'server returned an empty response body',
          null,
        );
      }
      try {
        await for (final result in _reader.readResults(
          body,
          perResult: perResult,
        )) {
          yield result;
        }
      } on ResponseException {
        await body.finish();
        finished = true;
        rethrow;
      }
      await body.finish();
      finished = true;
    } on ResponseException {
      rethrow;
    } catch (e, s) {
      final error = _sender.bodyError(_uri, e);
      if (error is FormatException) _sender.discardIdleSockets();
      Error.throwWithStackTrace(error, s);
    } finally {
      if (!finished) await body.cancel();
      response.release();
      if (body.largestQueued > _largestQueued) {
        _largestQueued = body.largestQueued;
      }
    }
  }

  Future<void> _throwResponseException(
    int statusCode,
    String? contentType,
    Uint8List body,
    String reasonPhrase,
  ) async {
    final message = 'Server returned HTTP $statusCode: $reasonPhrase';
    try {
      if (contentType != null && contentType.startsWith(_reader.mimeType)) {
        final decoded = await _reader.readResponse(body);
        final status = decoded['status'] as Map<String, dynamic>?;
        throw ResponseException(
          statusCode,
          status?['message'] as String? ?? message,
          status?['exception'] as String?,
        );
      }
      final decoded = jsonDecode(utf8.decode(body)) as Map<String, dynamic>;
      final status = decoded['status'] as Map<String, dynamic>?;
      throw ResponseException(
        statusCode,
        status?['message'] as String? ??
            decoded['message'] as String? ??
            decoded['error'] as String? ??
            message,
        null,
      );
    } catch (e) {
      if (e is ResponseException) rethrow;
      throw ResponseException(statusCode, message, null);
    }
  }

  /// Closes every HTTP connection to the server. A request in flight ends
  /// with a [ConnectionException]; a request made after this throws a
  /// [StateError].
  Future<void> close() async {
    isOpen = false;
    _sender.close();
  }

  /// The `User-Agent` value: `NotAvailable Gremlin-Dart.<version> <Dart
  /// version> <os>.<os version> <arch>`, with spaces in each part replaced
  /// by `_`, as the Python driver builds it.
  static final String userAgent = _buildUserAgent();

  static String _buildUserAgent() {
    String part(String Function() read) {
      try {
        final value = read().trim();
        return value.isEmpty ? 'NotAvailable' : value.replaceAll(' ', '_');
      } catch (_) {
        return 'NotAvailable';
      }
    }

    // Platform.version reads like `3.14.0 (stable) (...) on "linux_x64"`.
    final runtimeVersion = part(() => Platform.version.split(' ').first);
    final osName = part(() => Platform.operatingSystem);
    final osVersion = part(() => Platform.operatingSystemVersion);
    final arch = part(() {
      final abi = RegExp(r'on "([^"]+)"').firstMatch(Platform.version);
      final name = abi?.group(1) ?? '';
      return name.substring(name.indexOf('_') + 1);
    });
    return 'NotAvailable Gremlin-Dart.$gremlinDartVersion $runtimeVersion '
        '$osName.$osVersion $arch';
  }
}
