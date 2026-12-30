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

import 'dart:convert';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:test/test.dart';

import 'package:gremlin_dart/src/driver/auth.dart';
import 'package:gremlin_dart/src/driver/http_request.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/sigv4.dart';

const _graphBinary = 'application/vnd.graphbinary-v4.0';

HttpRequest _request([String url = 'https://host.example.com/gremlin']) =>
    HttpRequest('POST', Uri.parse(url), {
      'content-type': _graphBinary,
      'accept': _graphBinary,
    }, RequestMessage.build('g.V()').addG('g').create());

List<int> _hmac(List<int> key, String data) =>
    Hmac(sha256, key).convert(utf8.encode(data)).bytes;

// The SigV4 canonical request of a request to [uri] whose path needs no
// encoding and which has no query, signed with the [signed] headers that
// SigV4Signer.sign returned, computed here from the spec rather than through
// the signer.
String _canonicalOf(
  String method,
  Uri uri,
  String contentType,
  String host,
  Map<String, String> signed,
  List<int> body,
) {
  final headers = <String, String>{
    'content-type': contentType,
    'host': host,
    for (final MapEntry(:key, :value) in signed.entries)
      if (key.startsWith('x-amz-')) key: value,
  };
  final names = headers.keys.toList()..sort();
  return '$method\n${uri.path.isEmpty ? '/' : uri.path}\n\n'
      '${names.map((n) => '$n:${headers[n]}\n').join()}\n'
      '${names.join(';')}\n${sha256.convert(body)}';
}

// The signature SigV4 gives [canonical], computed here from the spec rather
// than through SigV4Signer.sign.
String _signatureOf(
  String canonical,
  String amzDate,
  String secret,
  String region,
  String service,
) {
  final date = amzDate.substring(0, 8);
  final scope = '$date/$region/$service/aws4_request';
  final stringToSign =
      'AWS4-HMAC-SHA256\n$amzDate\n$scope\n'
      '${sha256.convert(utf8.encode(canonical))}';
  final key = _hmac(
    _hmac(_hmac(_hmac(utf8.encode('AWS4$secret'), date), region), service),
    'aws4_request',
  );
  return Hmac(sha256, key).convert(utf8.encode(stringToSign)).toString();
}

void main() {
  // -------------------------------------------------------------------------
  // AwsCredentials
  // -------------------------------------------------------------------------
  group('AwsCredentials', () {
    test('stores all fields', () {
      const creds = AwsCredentials(
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        sessionToken: 'TOKEN',
      );
      expect(creds.accessKeyId, 'AKID');
      expect(creds.secretAccessKey, 'SECRET');
      expect(creds.sessionToken, 'TOKEN');
    });

    test('sessionToken defaults to null', () {
      const creds = AwsCredentials(accessKeyId: 'K', secretAccessKey: 'S');
      expect(creds.sessionToken, isNull);
    });
  });

  // -------------------------------------------------------------------------
  // StaticCredentialsProvider
  // -------------------------------------------------------------------------
  group('StaticCredentialsProvider', () {
    test('resolves to the stored credentials instance', () async {
      const creds = AwsCredentials(accessKeyId: 'K', secretAccessKey: 'S');
      expect(await StaticCredentialsProvider(creds).resolve(), same(creds));
    });
  });

  // -------------------------------------------------------------------------
  // EnvironmentCredentialsProvider
  // -------------------------------------------------------------------------
  group('EnvironmentCredentialsProvider', () {
    test('resolves all three vars from the provided env map', () async {
      final p = EnvironmentCredentialsProvider({
        'AWS_ACCESS_KEY_ID': 'ENVKID',
        'AWS_SECRET_ACCESS_KEY': 'ENVSECRET',
        'AWS_SESSION_TOKEN': 'ENVTOKEN',
      });
      final c = await p.resolve();
      expect(c.accessKeyId, 'ENVKID');
      expect(c.secretAccessKey, 'ENVSECRET');
      expect(c.sessionToken, 'ENVTOKEN');
    });

    test('sessionToken is null when AWS_SESSION_TOKEN absent', () async {
      final p = EnvironmentCredentialsProvider({
        'AWS_ACCESS_KEY_ID': 'K',
        'AWS_SECRET_ACCESS_KEY': 'S',
      });
      expect((await p.resolve()).sessionToken, isNull);
    });

    test('throws StateError when access key id missing', () {
      final p = EnvironmentCredentialsProvider({'AWS_SECRET_ACCESS_KEY': 'S'});
      expect(p.resolve(), throwsA(isA<StateError>()));
    });

    test('throws StateError when secret access key missing', () {
      final p = EnvironmentCredentialsProvider({'AWS_ACCESS_KEY_ID': 'K'});
      expect(p.resolve(), throwsA(isA<StateError>()));
    });

    test('throws StateError when both keys missing', () {
      expect(
        EnvironmentCredentialsProvider({}).resolve(),
        throwsA(isA<StateError>()),
      );
    });
  });

  // -------------------------------------------------------------------------
  // SigV4Signer.sign
  // -------------------------------------------------------------------------
  group('SigV4Signer.sign', () {
    final signer = SigV4Signer(
      region: 'service-region-1',
      service: 'service-name',
    );
    final uri = Uri.parse('https://host.example.com/gremlin');
    final fixedNow = DateTime.utc(2024, 1, 15, 12, 0, 0);
    final headers = <String, dynamic>{
      'Content-Type': 'application/vnd.graphbinary-v4.0',
    };

    test('x-amz-date matches the fixed timestamp', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      expect(r['x-amz-date'], '20240115T120000Z');
    });

    test('authorization starts with AWS4-HMAC-SHA256', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKIDEXAMPLE',
        secretAccessKey: 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY',
        now: fixedNow,
      );
      expect(r['authorization'], startsWith('AWS4-HMAC-SHA256 '));
    });

    test('authorization Credential scope is correct', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKIDEXAMPLE',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      expect(
        r['authorization'],
        contains(
          'Credential=AKIDEXAMPLE/20240115/service-region-1/service-name/aws4_request,',
        ),
      );
    });

    test(
      'SignedHeaders are content-type, host and the returned x-amz headers',
      () {
        final r = signer.sign(
          method: 'POST',
          uri: uri,
          headers: headers,
          body: Uint8List(0),
          accessKeyId: 'AKID',
          secretAccessKey: 'SECRET',
          now: fixedNow,
        );
        expect(
          r['authorization'],
          contains(
            'SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date,',
          ),
        );
      },
    );

    test('Signature component is 64 lowercase hex chars', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      final m = RegExp(
        r'Signature=([a-f0-9]+)$',
      ).firstMatch(r['authorization']!);
      expect(m, isNotNull);
      expect(m!.group(1)!.length, 64);
    });

    test('signing is deterministic for same inputs', () {
      final r1 = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      final r2 = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      expect(r1['authorization'], equals(r2['authorization']));
    });

    test('different bodies produce different signatures', () {
      final r1 = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List.fromList([1, 2, 3]),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      final r2 = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List.fromList([4, 5, 6]),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      expect(r1['authorization'], isNot(equals(r2['authorization'])));
    });

    test('no session token: x-amz-security-token absent', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      expect(r.containsKey('x-amz-security-token'), isFalse);
      expect(r['authorization'], isNot(contains('x-amz-security-token')));
    });

    test(
      'with session token: x-amz-security-token present and in SignedHeaders',
      () {
        final r = signer.sign(
          method: 'POST',
          uri: uri,
          headers: headers,
          body: Uint8List(0),
          accessKeyId: 'AKID',
          secretAccessKey: 'SECRET',
          sessionToken: 'MYTOKEN',
          now: fixedNow,
        );
        expect(r['x-amz-security-token'], 'MYTOKEN');
        expect(
          r['authorization'],
          contains('x-amz-date;x-amz-security-token,'),
        );
      },
    );

    test('content-type lookup is case-insensitive', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: {'content-type': 'application/vnd.graphbinary-v4.0'},
        body: Uint8List(0),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      expect(r['authorization'], contains('content-type'));
    });

    test('x-amz-content-sha256 is the SHA-256 of the body', () {
      final body = Uint8List.fromList([1, 2, 3]);
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: body,
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        now: fixedNow,
      );
      expect(r['x-amz-content-sha256'], sha256.convert(body).toString());
    });

    test('returns only authorization and the x-amz headers', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        sessionToken: 'TOKEN',
        now: fixedNow,
      );
      expect(
        r.keys,
        unorderedEquals([
          'authorization',
          'x-amz-content-sha256',
          'x-amz-date',
          'x-amz-security-token',
        ]),
      );
    });

    test('matches the signature computed from the spec', () {
      final body = Uint8List.fromList(utf8.encode('{"gremlin":"g.V()"}'));
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: body,
        accessKeyId: 'AKID',
        secretAccessKey: 'SECRET',
        sessionToken: 'TOKEN',
        now: fixedNow,
      );
      final canonical = _canonicalOf(
        'POST',
        uri,
        'application/vnd.graphbinary-v4.0',
        'host.example.com',
        r,
        body,
      );
      expect(
        r['authorization'],
        endsWith(
          'Signature=${_signatureOf(canonical, '20240115T120000Z', 'SECRET', 'service-region-1', 'service-name')}',
        ),
      );
    });
  });

  // -------------------------------------------------------------------------
  // Auth.sigv4
  // -------------------------------------------------------------------------
  group('Auth.sigv4', () {
    const creds = AwsCredentials(
      accessKeyId: 'AKIDEXAMPLE',
      secretAccessKey: 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY',
    );
    final auth = Auth.sigv4(
      region: 'service-region-1',
      service: 'service-name',
      credentials: const StaticCredentialsProvider(creds),
    );

    test('adds authorization and x-amz-date headers', () async {
      final request = _request();
      await auth(request);
      expect(request.headers['authorization'], startsWith('AWS4-HMAC-SHA256 '));
      expect(request.headers['x-amz-date'], matches(r'^\d{8}T\d{6}Z$'));
      expect(request.headers.containsKey('x-amz-security-token'), isFalse);
    });

    test('with session token: x-amz-security-token forwarded', () async {
      final request = _request();
      await Auth.sigv4(
        region: 'service-region-1',
        service: 'service-name',
        credentials: const StaticCredentialsProvider(
          AwsCredentials(
            accessKeyId: 'AKID',
            secretAccessKey: 'SECRET',
            sessionToken: 'SESS_TOKEN_XYZ',
          ),
        ),
      )(request);
      expect(request.headers['x-amz-security-token'], 'SESS_TOKEN_XYZ');
    });

    test('signs the serialized body and leaves it as the body', () async {
      final request = _request();
      await auth(request);
      expect(request.body, isA<Uint8List>());
      final body = request.body as Uint8List;
      final amzDate = request.headers['x-amz-date']!;
      final canonical = _canonicalOf(
        'POST',
        request.uri,
        _graphBinary,
        'host.example.com',
        request.headers.cast(),
        body,
      );
      expect(
        request.headers['authorization'],
        endsWith(
          'Signature=${_signatureOf(canonical, amzDate, creds.secretAccessKey, 'service-region-1', 'service-name')}',
        ),
      );
    });

    test('an interceptor Content-Type is signed once, as sent', () async {
      final request = _request();
      final before = request.headers.length;
      request.headers['Content-Type'] = 'application/x-test';
      expect(request.headers.length, before);
      expect(request.headers['CONTENT-TYPE'], 'application/x-test');

      await auth(request);
      final amzDate = request.headers['x-amz-date']!;
      final canonical = _canonicalOf(
        request.method,
        request.uri,
        'application/x-test',
        'host.example.com',
        request.headers.cast(),
        request.serializeBody(),
      );
      expect(
        'content-type:application/x-test'.allMatches(canonical),
        hasLength(1),
      );
      expect(canonical, isNot(contains(_graphBinary)));
      expect(
        request.headers['authorization'],
        endsWith(
          'Signature=${_signatureOf(canonical, amzDate, creds.secretAccessKey, 'service-region-1', 'service-name')}',
        ),
      );
    });

    test('a custom credentials provider signs with its access key', () async {
      final request = _request();
      await Auth.sigv4(
        region: 'r',
        service: 's',
        credentials: _CustomProvider(),
      )(request);
      expect(
        request.headers['authorization'],
        contains('Credential=CUSTOMKEY/'),
      );
    });

    test('a credentials provider error reaches the caller unchanged', () async {
      final request = _request();
      final failing = Auth.sigv4(
        region: 'r',
        service: 's',
        credentials: EnvironmentCredentialsProvider({}),
      );
      await expectLater(
        Future.sync(() => failing(request)),
        throwsA(isA<StateError>()),
      );
      expect(request.headers.containsKey('authorization'), isFalse);
    });

    test('an empty region or service is an ArgumentError', () {
      expect(
        () => Auth.sigv4(region: '', service: 's'),
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'region')),
      );
      expect(
        () => Auth.sigv4(region: 'r', service: ''),
        throwsA(isA<ArgumentError>().having((e) => e.name, 'name', 'service')),
      );
    });
  });

  // -------------------------------------------------------------------------
  // SigV4Signer URI signing: host header and path/query coverage
  // -------------------------------------------------------------------------
  group('SigV4Signer URI signing', () {
    final signer = SigV4Signer(
      region: 'service-region-1',
      service: 'service-name',
    );
    final now = DateTime.utc(2024, 1, 15, 12, 0, 0);
    final headers = <String, dynamic>{'Content-Type': 'application/json'};

    Map<String, String> sign(Uri uri) => signer.sign(
      method: 'GET',
      uri: uri,
      headers: headers,
      body: Uint8List(0),
      accessKeyId: 'AKID',
      secretAccessKey: 'SECRET',
      now: now,
    );

    test('HTTPS default port 443 gives same signature as explicit :443', () {
      final r1 = sign(Uri.parse('https://host.example.com/path'));
      final r2 = sign(Uri.parse('https://host.example.com:443/path'));
      expect(r1['authorization'], equals(r2['authorization']));
    });

    test(
      'non-default port 8182 gives different signature than default port',
      () {
        final rDefault = sign(Uri.parse('https://host.example.com/path'));
        final rCustom = sign(Uri.parse('https://host.example.com:8182/path'));
        expect(
          rDefault['authorization'],
          isNot(equals(rCustom['authorization'])),
        );
      },
    );

    test('different path segments produce different signatures', () {
      final r1 = sign(Uri.parse('https://host.example.com/a/b/c'));
      final r2 = sign(Uri.parse('https://host.example.com/a/b/d'));
      expect(r1['authorization'], isNot(equals(r2['authorization'])));
    });

    test('query parameters are included in the signature', () {
      final r1 = sign(Uri.parse('https://host.example.com/path?foo=bar'));
      final r2 = sign(Uri.parse('https://host.example.com/path?foo=baz'));
      expect(r1['authorization'], isNot(equals(r2['authorization'])));
    });

    test('URI with query differs from URI without query', () {
      final r1 = sign(Uri.parse('https://host.example.com/path'));
      final r2 = sign(Uri.parse('https://host.example.com/path?x=1'));
      expect(r1['authorization'], isNot(equals(r2['authorization'])));
    });

    test('a non-default port is signed in the host header', () {
      final uri = Uri.parse('https://host.example.com:8182/gremlin');
      final r = sign(uri);
      final canonical = _canonicalOf(
        'GET',
        uri,
        'application/json',
        'host.example.com:8182',
        r,
        Uint8List(0),
      );
      expect(
        r['authorization'],
        endsWith(
          'Signature=${_signatureOf(canonical, '20240115T120000Z', 'SECRET', 'service-region-1', 'service-name')}',
        ),
      );
    });

    test('an IPv6 host is signed with its brackets', () {
      final uri = Uri.parse('https://[::1]:8182/gremlin');
      final r = sign(uri);
      final canonical = _canonicalOf(
        'GET',
        uri,
        'application/json',
        '[::1]:8182',
        r,
        Uint8List(0),
      );
      expect(
        r['authorization'],
        endsWith(
          'Signature=${_signatureOf(canonical, '20240115T120000Z', 'SECRET', 'service-region-1', 'service-name')}',
        ),
      );
    });
  });
}

class _CustomProvider implements AwsCredentialsProvider {
  @override
  Future<AwsCredentials> resolve() async =>
      const AwsCredentials(accessKeyId: 'CUSTOMKEY', secretAccessKey: 'S');
}
