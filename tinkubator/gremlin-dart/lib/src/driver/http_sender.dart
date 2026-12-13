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

// Sends the final request bytes over HTTP with dart:io's HttpClient. The
// package barrel does not export this file, so its types never reach a
// caller: every transport failure becomes a ConnectionException.

import 'dart:async';
import 'dart:io' as io;
import 'dart:typed_data';

import 'connection.dart' show SslOptions;
import 'response_body.dart' show InflateException;
import 'response_error.dart';

/// The status and headers (lower-case names, values joined by `, `) of a
/// response, and its body as `dart:io` delivers it.
class HttpSenderResponse {
  final int statusCode;
  final Map<String, String> headers;

  /// The body chunks, not inflated; with a read timeout, a wait longer than
  /// it ends the stream with a [TimeoutException].
  final Stream<List<int>> body;

  /// Whether the server marked the body `Content-Encoding: deflate`.
  final bool deflated;

  final void Function() _abort;
  final void Function() _release;

  HttpSenderResponse._(
    this.statusCode,
    this.headers,
    this.body,
    this.deflated,
    this._abort,
    this._release,
  );

  /// Destroys the socket the response arrives on instead of pooling it.
  void abort() => _abort();

  /// Called once the body has been read or abandoned.
  void release() => _release();
}

/// Owns the HTTP client and its connection pool for one `Connection`.
///
/// The pool keeps at most `maxConnections` sockets to the host; a request
/// beyond that waits in the client's queue for a free socket. A socket goes
/// back to the pool once its response body has been read to the end, whatever
/// the status. A socket whose response exceeds the read timeout is
/// destroyed. So is one the caller aborts, or that the caller cannot decode
/// and reports with [discardIdleSockets].
///
/// The client never negotiates compression by itself: it sends no
/// `Accept-Encoding` or `User-Agent` of its own, and it reports a body the
/// server marks `Content-Encoding: deflate` as [HttpSenderResponse.deflated].
class HttpSender {
  final Duration? _readTimeout;
  final io.HttpClient Function() _newClient;
  io.HttpClient _client;
  // Clients replaced by [discardIdleSockets], closed but possibly still
  // reading a response.
  final List<io.HttpClient> _retired = [];
  final Set<io.HttpClientRequest> _inFlight = {};
  final Map<Completer<HttpSenderResponse>, Uri> _pending = {};
  bool _closed = false;

  HttpSender({
    required Duration connectTimeout,
    required Duration? readTimeout,
    required Duration idleTimeout,
    required int maxConnections,
    SslOptions? ssl,
  }) : this._(
         readTimeout,
         () => _buildClient(idleTimeout, connectTimeout, maxConnections, ssl),
       );

  HttpSender._(this._readTimeout, this._newClient) : _client = _newClient();

  static io.HttpClient _buildClient(
    Duration idleTimeout,
    Duration connectTimeout,
    int maxConnections,
    SslOptions? ssl,
  ) {
    io.SecurityContext? ctx;

    if (ssl != null) {
      final needsCtx =
          ssl.trustedCertificates != null ||
          ssl.trustedCertificatesPath != null ||
          ssl.clientCertificate != null ||
          ssl.clientCertificatePath != null ||
          ssl.privateKey != null ||
          ssl.privateKeyPath != null;

      if (needsCtx) {
        ctx = io.SecurityContext(withTrustedRoots: true);

        if (ssl.trustedCertificates != null) {
          ctx.setTrustedCertificatesBytes(ssl.trustedCertificates!);
        } else if (ssl.trustedCertificatesPath != null) {
          ctx.setTrustedCertificates(ssl.trustedCertificatesPath!);
        }

        if (ssl.clientCertificate != null) {
          ctx.useCertificateChainBytes(ssl.clientCertificate!);
        } else if (ssl.clientCertificatePath != null) {
          ctx.useCertificateChain(ssl.clientCertificatePath!);
        }

        if (ssl.privateKey != null) {
          ctx.usePrivateKeyBytes(
            ssl.privateKey!,
            password: ssl.privateKeyPassword,
          );
        } else if (ssl.privateKeyPath != null) {
          ctx.usePrivateKey(
            ssl.privateKeyPath!,
            password: ssl.privateKeyPassword,
          );
        }
      }
    }

    final client = ctx != null ? io.HttpClient(context: ctx) : io.HttpClient();

    client
      ..autoUncompress = false
      ..userAgent = null
      ..idleTimeout = idleTimeout
      ..connectionTimeout = connectTimeout
      ..maxConnectionsPerHost = maxConnections;

    if (ssl?.skipCertificateVerification == true) {
      client.badCertificateCallback = (_, __, ___) => true;
    }

    return client;
  }

  /// Sends [body] with [method] to [uri] with exactly [headers], and
  /// returns the response once its headers have arrived.
  ///
  /// Throws a [ConnectionException] when the server cannot be reached, no
  /// headers arrive within the read timeout, or [close] is called first. The
  /// caller reads the body and passes an error it raises to [bodyError].
  Future<HttpSenderResponse> send(
    String method,
    Uri uri,
    Map<String, String> headers,
    Uint8List body,
  ) async {
    if (_closed) {
      throw ConnectionException(uri, 'connection closed', null);
    }
    // close() completes this with a ConnectionException, so a request still
    // waiting for a free socket ends too.
    final result = Completer<HttpSenderResponse>();
    _pending[result] = uri;
    unawaited(
      _send(method, uri, headers, body).then(
        (response) {
          if (!result.isCompleted) {
            result.complete(response);
          } else {
            response.abort();
            response.release();
          }
        },
        onError: (Object e, StackTrace s) {
          if (!result.isCompleted) result.completeError(e, s);
        },
      ),
    );
    try {
      return await result.future;
    } catch (e) {
      throw bodyError(uri, e);
    } finally {
      _pending.remove(result);
    }
  }

  /// The [ConnectionException] for a transport error met while reading a
  /// response from [uri]; any other error unchanged.
  Object bodyError(Uri uri, Object e) {
    if (e is ConnectionException) return e;
    if (e is TimeoutException) {
      return ConnectionException(
        uri,
        'no response bytes within the read timeout of '
        '${_readTimeout?.inMilliseconds} ms',
        e,
      );
    }
    if (e is InflateException) {
      return ConnectionException(
        uri,
        'the deflated response body could not be inflated: ${e.cause}',
        e.cause,
      );
    }
    if (_closed) return ConnectionException(uri, 'connection closed', e);
    if (e is FormatException) return e;
    return ConnectionException(uri, 'request failed: $e', e);
  }

  /// Whether [close] has been called.
  bool get isClosed => _closed;

  Future<HttpSenderResponse> _send(
    String method,
    Uri uri,
    Map<String, String> headers,
    Uint8List body,
  ) async {
    final io.HttpClientRequest request;
    try {
      request = await _client.openUrl(method, uri);
    } catch (e) {
      // No request exists yet, so no byte has reached the server.
      throw OpenFailedException(uri, 'could not connect: $e', e);
    }
    if (_closed) {
      request.abort();
      throw ConnectionException(uri, 'connection closed', null);
    }
    _inFlight.add(request);
    // The request stays in flight until the caller releases its response.
    var released = true;
    try {
      // dart:io adds `Accept-Encoding: gzip` to every request.
      request.headers.removeAll(io.HttpHeaders.acceptEncodingHeader);
      headers.forEach(request.headers.set);
      request.contentLength = body.length;
      request.add(body);

      // readTimeout bounds every wait for response bytes: the status line
      // and headers, then each chunk of the body. On a timeout the request
      // is aborted, which destroys its socket instead of pooling it.
      final readTimeout = _readTimeout;
      final io.HttpClientResponse response;
      if (readTimeout == null) {
        response = await request.close();
      } else {
        response = await request.close().timeout(
          readTimeout,
          onTimeout: () {
            request.abort();
            throw TimeoutException('no response headers', readTimeout);
          },
        );
      }

      final deflated =
          response.headers
              .value(io.HttpHeaders.contentEncodingHeader)
              ?.trim()
              .toLowerCase() ==
          'deflate';
      final chunked = response.headers.chunkedTransferEncoding;
      final Stream<List<int>> timed = readTimeout == null
          ? response
          : response.timeout(
              readTimeout,
              onTimeout: (sink) {
                request.abort();
                sink.addError(
                  TimeoutException('no response body bytes', readTimeout),
                );
                sink.close();
              },
            );
      // Gremlin Server ends every chunked response with trailing headers
      // (HttpResponseCoordinator.writeTerminal), and dart:io's parser fails
      // on them after the last chunk, when the body is complete. dart:io then
      // destroys the socket instead of pooling it.
      final chunks = timed.handleError(
        (_) {},
        test: (e) =>
            chunked &&
            e is io.HttpException &&
            e.message.startsWith('Failed to parse HTTP'),
      );

      final responseHeaders = <String, String>{};
      response.headers.forEach((name, values) {
        responseHeaders[name.toLowerCase()] = values.join(', ');
      });
      released = false;
      return HttpSenderResponse._(
        response.statusCode,
        responseHeaders,
        chunks,
        deflated,
        request.abort,
        () => _inFlight.remove(request),
      );
    } finally {
      if (released) _inFlight.remove(request);
    }
  }

  /// Closes the socket of a response that could not be read, after
  /// dart:io may have returned it to the pool.
  ///
  /// dart:io pools a socket as soon as the last body byte is parsed, which
  /// can happen before the caller sees that byte, and cannot close one
  /// pooled socket. So this replaces the client: the old one closes every
  /// idle socket now, the failed one included, and each socket still in use
  /// when its response ends. The new client does not count those sockets
  /// against `maxConnections`.
  void discardIdleSockets() {
    if (_closed) return;
    final old = _client;
    _client = _newClient();
    _retired.add(old);
    old.close();
  }

  /// Closes every socket, idle or in use. Requests in flight end with a
  /// [ConnectionException].
  void close() {
    if (_closed) return;
    _closed = true;
    for (final request in _inFlight.toList()) {
      request.abort();
    }
    _client.close(force: true);
    for (final client in _retired) {
      client.close(force: true);
    }
    _pending.forEach((result, uri) {
      if (!result.isCompleted) {
        result.completeError(
          ConnectionException(uri, 'connection closed', null),
        );
      }
    });
  }
}

/// A [ConnectionException] raised when `HttpClient.openUrl` fails: the
/// connection was refused, the host was not found, the connect timeout
/// expired or the TLS handshake failed. Nothing was sent, so `Cluster` may
/// try another host.
class OpenFailedException extends ConnectionException {
  const OpenFailedException(super.uri, super.message, super.cause);
}
