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

import 'dart:typed_data';

import 'package:aws_common/aws_common.dart' show AWSHttpMethod, AWSHttpRequest;
import 'package:aws_signature_v4/aws_signature_v4.dart' as aws;

/// Computes AWS Signature Version 4 signing headers for an HTTP request
/// through `package:aws_signature_v4`.
class SigV4Signer {
  final String region;
  final String service;

  const SigV4Signer({required this.region, required this.service});

  /// Returns the headers to add to the request: `authorization`,
  /// `x-amz-date`, `x-amz-content-sha256` and, when [sessionToken] is
  /// non-null, `x-amz-security-token`.
  ///
  /// The signature covers the `content-type` of [headers] (looked up without
  /// regard to case), the `host` header that is sent for [uri], the returned
  /// `x-amz-*` headers and [body]. Pass [now] to fix the signing time.
  Map<String, String> sign({
    required String method,
    required Uri uri,
    required Map<String, dynamic> headers,
    required Uint8List body,
    required String accessKeyId,
    required String secretAccessKey,
    String? sessionToken,
    DateTime? now,
  }) {
    final signer = aws.AWSSigV4Signer(
      credentialsProvider: aws.AWSCredentialsProvider(
        aws.AWSCredentials(accessKeyId, secretAccessKey, sessionToken),
      ),
    );
    final scope = aws.AWSCredentialScope.raw(
      region: region,
      service: service,
      dateTime: now == null ? null : aws.AWSDateTime(now),
    );
    final signed = signer.signSync(
      AWSHttpRequest(
        method: AWSHttpMethod.fromString(method),
        uri: uri,
        headers: {
          'content-type': _findContentType(headers),
          // The signer would sign Uri.host, without the port or the brackets
          // of an IPv6 address, so give it the Host header that is sent.
          'host': _hostHeader(uri),
        },
        body: body,
      ),
      credentialScope: scope,
    );
    // Leave out the user-agent the signer adds, which is not signed and would
    // replace the driver's own.
    return {
      for (final MapEntry(:key, :value) in signed.headers.entries)
        if (key.toLowerCase() case final name
            when name == 'authorization' || name.startsWith('x-amz-'))
          name: value,
    };
  }

  // Uri.host drops the brackets of an IPv6 address; the Host header keeps
  // them.
  static String _hostHeader(Uri uri) {
    final host = uri.host.contains(':') ? '[${uri.host}]' : uri.host;
    final isDefault =
        (uri.scheme == 'https' && uri.port == 443) ||
        (uri.scheme == 'http' && uri.port == 80);
    return isDefault ? host : '$host:${uri.port}';
  }

  static String _findContentType(Map<String, dynamic> headers) {
    for (final entry in headers.entries) {
      if (entry.key.toLowerCase() == 'content-type') {
        return entry.value?.toString().trim() ?? '';
      }
    }
    return '';
  }
}
