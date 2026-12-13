// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0

/// An error status from the server: an HTTP status that is not 2xx, or a
/// failure status in the response body after the results.
class ResponseException implements Exception {
  /// The HTTP status, or the status code in the response body.
  final int statusCode;

  /// The message the server sent, or the HTTP status line when it sent none.
  final String serverMessage;

  /// The name of the exception the server reported, if any.
  final String? serverException;

  const ResponseException(
    this.statusCode,
    this.serverMessage,
    this.serverException,
  );

  /// Throws a [ResponseException] when the in-body response [status] carries a
  /// failure code. The server reports errors raised while a traversal is being
  /// iterated here, after it has already sent HTTP 200.
  static void throwIfFailed(Map<String, dynamic>? status) {
    final code = status?['code'] as int?;
    if (code == null ||
        code == 0 ||
        code == 200 ||
        code == 204 ||
        code == 206) {
      return;
    }
    throw ResponseException(
      code,
      status!['message'] as String? ?? 'Server error (code $code)',
      status['exception'] as String?,
    );
  }

  @override
  String toString() {
    final parts = ['status=$statusCode', 'serverMessage=$serverMessage'];
    if (serverException != null) parts.add('serverException=$serverException');
    return 'ResponseException(${parts.join(', ')})';
  }
}

/// A transport failure talking to [uri]: the connection was refused or
/// reset, the host was not found, the TLS handshake failed, a timeout
/// expired, or the response could not be read. [cause] holds the original
/// error.
class ConnectionException implements Exception {
  final Uri uri;
  final String message;
  final Object? cause;

  const ConnectionException(this.uri, this.message, this.cause);

  @override
  String toString() =>
      'ConnectionException($uri: $message${cause == null ? '' : ', cause: $cause'})';
}
