// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0

import 'dart:convert';
import 'dart:io' as io;

import 'http_request.dart';
import 'sigv4.dart';

/// Builds the `auth` interceptor of a `ConnectionOptions` or
/// `ClusterBuilder.auth`. It runs after every other interceptor, so it sees
/// the request as it is sent.
abstract final class Auth {
  /// Sends an HTTP `Authorization: Basic` header built from [username] and
  /// [password].
  ///
  /// Throws an [ArgumentError] when [username] contains `:` (RFC 7617).
  static RequestInterceptor basic(String username, String password) {
    if (username.contains(':')) {
      throw ArgumentError.value(
        username,
        'username',
        'must not contain ":" (RFC 7617)',
      );
    }
    final value = 'Basic ${base64Encode(utf8.encode('$username:$password'))}';
    return (request) {
      request.headers['authorization'] = value;
    };
  }

  /// Signs each request with AWS Signature Version 4 for [region] and
  /// [service], the service name the SigV4-secured system expects.
  ///
  /// [credentials] null means an [EnvironmentCredentialsProvider], created on
  /// the first request. An exception from the provider reaches the caller
  /// unchanged and nothing is sent. The signature covers the final body bytes
  /// and the `content-type`, `host` and `x-amz-*` headers.
  ///
  /// Throws an [ArgumentError] when [region] or [service] is empty.
  static RequestInterceptor sigv4({
    required String region,
    required String service,
    AwsCredentialsProvider? credentials,
  }) {
    if (region.isEmpty) {
      throw ArgumentError.value(region, 'region', 'must not be empty');
    }
    if (service.isEmpty) {
      throw ArgumentError.value(service, 'service', 'must not be empty');
    }
    final signer = SigV4Signer(region: region, service: service);
    var provider = credentials;
    return (request) async {
      final creds = await (provider ??= EnvironmentCredentialsProvider())
          .resolve();
      final body = request.serializeBody();
      final signed = signer.sign(
        method: request.method,
        uri: request.uri,
        headers: request.headers,
        body: body,
        accessKeyId: creds.accessKeyId,
        secretAccessKey: creds.secretAccessKey,
        sessionToken: creds.sessionToken,
      );
      request.headers.addAll(signed);
    };
  }
}

// ---------------------------------------------------------------------------
// AWS SigV4 auth
// ---------------------------------------------------------------------------

/// Immutable AWS credentials used for SigV4 request signing.
class AwsCredentials {
  final String accessKeyId;
  final String secretAccessKey;

  /// Temporary session token (from STS AssumeRole, EC2 instance profile, etc.).
  final String? sessionToken;

  const AwsCredentials({
    required this.accessKeyId,
    required this.secretAccessKey,
    this.sessionToken,
  });
}

/// Source of [AwsCredentials].  Implement to add custom providers (e.g.
/// instance metadata service, credential file, secrets manager).
abstract class AwsCredentialsProvider {
  Future<AwsCredentials> resolve();
}

/// Returns a fixed set of credentials.
class StaticCredentialsProvider implements AwsCredentialsProvider {
  final AwsCredentials _creds;

  const StaticCredentialsProvider(this._creds);

  @override
  Future<AwsCredentials> resolve() async => _creds;
}

/// Reads credentials from environment variables.
///
/// Variables read:
/// - `AWS_ACCESS_KEY_ID`
/// - `AWS_SECRET_ACCESS_KEY`
/// - `AWS_SESSION_TOKEN` (optional)
///
/// Pass a custom [env] map in tests to avoid touching [io.Platform.environment].
class EnvironmentCredentialsProvider implements AwsCredentialsProvider {
  final Map<String, String> _env;

  EnvironmentCredentialsProvider([Map<String, String>? env])
    : _env = env ?? io.Platform.environment;

  @override
  Future<AwsCredentials> resolve() async {
    final id = _env['AWS_ACCESS_KEY_ID'] ?? '';
    final secret = _env['AWS_SECRET_ACCESS_KEY'] ?? '';
    if (id.isEmpty || secret.isEmpty) {
      throw StateError(
        'AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set in the environment',
      );
    }
    return AwsCredentials(
      accessKeyId: id,
      secretAccessKey: secret,
      sessionToken: _env['AWS_SESSION_TOKEN'],
    );
  }
}
