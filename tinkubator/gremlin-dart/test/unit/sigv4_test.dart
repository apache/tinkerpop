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
  final key = SigV4Signer.deriveSigningKey(secret, date, region, service);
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
  // SigV4Signer.encode
  // -------------------------------------------------------------------------
  group('SigV4Signer.encode', () {
    test('leaves unreserved chars unchanged', () {
      expect(SigV4Signer.encode('ABCxyz012-_.~'), 'ABCxyz012-_.~');
    });

    test('encodes space as %20', () {
      expect(SigV4Signer.encode('hello world'), 'hello%20world');
    });

    test('encodes forward slash', () {
      expect(SigV4Signer.encode('/a/b'), '%2Fa%2Fb');
    });

    test('encodes plus sign', () {
      expect(SigV4Signer.encode('a+b'), 'a%2Bb');
    });

    test('encodes exclamation mark (not SigV4 unreserved)', () {
      expect(SigV4Signer.encode('a!b'), 'a%21b');
    });

    test('encodes multibyte UTF-8 correctly', () {
      // 'é' = UTF-8 bytes 0xC3 0xA9
      expect(SigV4Signer.encode('é'), '%C3%A9');
    });
  });

  // -------------------------------------------------------------------------
  // SigV4Signer date formatting
  // -------------------------------------------------------------------------
  group('SigV4Signer date formatting', () {
    test('formatDate produces yyyyMMdd', () {
      expect(SigV4Signer.formatDate(DateTime.utc(2024, 1, 5)), '20240105');
    });

    test('formatDate zero-pads single-digit month and day', () {
      expect(SigV4Signer.formatDate(DateTime.utc(2024, 3, 9)), '20240309');
    });

    test('formatDateTime produces yyyyMMddTHHmmssZ', () {
      expect(
        SigV4Signer.formatDateTime(DateTime.utc(2024, 1, 5, 8, 3, 7)),
        '20240105T080307Z',
      );
    });
  });

  // -------------------------------------------------------------------------
  // SigV4Signer.hexSha256
  // -------------------------------------------------------------------------
  group('SigV4Signer.hexSha256', () {
    test('empty input produces well-known SHA-256', () {
      expect(
        SigV4Signer.hexSha256([]),
        'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
      );
    });

    test('returns 64 lowercase hex chars', () {
      final h = SigV4Signer.hexSha256([1, 2, 3]);
      expect(h.length, 64);
      expect(h, matches(r'^[a-f0-9]+$'));
    });
  });

  // -------------------------------------------------------------------------
  // SigV4Signer.deriveSigningKey
  // -------------------------------------------------------------------------
  group('SigV4Signer.deriveSigningKey', () {
    test('produces exactly 32 bytes (256 bits)', () {
      final k = SigV4Signer.deriveSigningKey(
        'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY',
        '20150830',
        'service-region-1',
        'service-name',
      );
      expect(k.length, 32);
    });

    test('is deterministic for same inputs', () {
      final k1 = SigV4Signer.deriveSigningKey(
        'S',
        '20240101',
        'service-region-1',
        'service-name',
      );
      final k2 = SigV4Signer.deriveSigningKey(
        'S',
        '20240101',
        'service-region-1',
        'service-name',
      );
      expect(k1, equals(k2));
    });

    test('differs when date changes', () {
      final k1 = SigV4Signer.deriveSigningKey(
        'S',
        '20240101',
        'service-region-1',
        'service-name',
      );
      final k2 = SigV4Signer.deriveSigningKey(
        'S',
        '20240102',
        'service-region-1',
        'service-name',
      );
      expect(k1, isNot(equals(k2)));
    });

    test('differs when region changes', () {
      final k1 = SigV4Signer.deriveSigningKey(
        'S',
        '20240101',
        'service-region-1',
        'service-name',
      );
      final k2 = SigV4Signer.deriveSigningKey(
        'S',
        '20240101',
        'service-region-2',
        'service-name',
      );
      expect(k1, isNot(equals(k2)));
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

    test('Authorization starts with AWS4-HMAC-SHA256', () {
      final r = signer.sign(
        method: 'POST',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        accessKeyId: 'AKIDEXAMPLE',
        secretAccessKey: 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY',
        now: fixedNow,
      );
      expect(r['Authorization'], startsWith('AWS4-HMAC-SHA256 '));
    });

    test('Authorization Credential scope is correct', () {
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
        r['Authorization'],
        contains(
          'Credential=AKIDEXAMPLE/20240115/service-region-1/service-name/aws4_request,',
        ),
      );
    });

    test(
      'Authorization SignedHeaders includes content-type;host;x-amz-date',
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
          r['Authorization'],
          contains('SignedHeaders=content-type;host;x-amz-date,'),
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
      ).firstMatch(r['Authorization']!);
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
      expect(r1['Authorization'], equals(r2['Authorization']));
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
      expect(r1['Authorization'], isNot(equals(r2['Authorization'])));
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
      expect(r['Authorization'], isNot(contains('x-amz-security-token')));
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
          r['Authorization'],
          contains('content-type;host;x-amz-date;x-amz-security-token'),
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
      expect(r['Authorization'], contains('content-type'));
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
      final canonical =
          SigV4Signer(
            region: 'service-region-1',
            service: 'service-name',
          ).canonicalRequest(
            method: 'POST',
            uri: request.uri,
            headers: request.headers,
            body: body,
            amzDate: amzDate,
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
      final canonical =
          SigV4Signer(
            region: 'service-region-1',
            service: 'service-name',
          ).canonicalRequest(
            method: request.method,
            uri: request.uri,
            headers: request.headers,
            body: request.serializeBody(),
            amzDate: amzDate,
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
      expect(r1['Authorization'], equals(r2['Authorization']));
    });

    test(
      'non-default port 8182 gives different signature than default port',
      () {
        final rDefault = sign(Uri.parse('https://host.example.com/path'));
        final rCustom = sign(Uri.parse('https://host.example.com:8182/path'));
        expect(
          rDefault['Authorization'],
          isNot(equals(rCustom['Authorization'])),
        );
      },
    );

    test('different path segments produce different signatures', () {
      final r1 = sign(Uri.parse('https://host.example.com/a/b/c'));
      final r2 = sign(Uri.parse('https://host.example.com/a/b/d'));
      expect(r1['Authorization'], isNot(equals(r2['Authorization'])));
    });

    test('query parameters are included in the signature', () {
      final r1 = sign(Uri.parse('https://host.example.com/path?foo=bar'));
      final r2 = sign(Uri.parse('https://host.example.com/path?foo=baz'));
      expect(r1['Authorization'], isNot(equals(r2['Authorization'])));
    });

    test('URI with query differs from URI without query', () {
      final r1 = sign(Uri.parse('https://host.example.com/path'));
      final r2 = sign(Uri.parse('https://host.example.com/path?x=1'));
      expect(r1['Authorization'], isNot(equals(r2['Authorization'])));
    });

    test('an IPv6 host is signed with its brackets', () {
      final uri = Uri.parse('https://[::1]:8182/gremlin');
      final r = sign(uri);
      final canonical = signer.canonicalRequest(
        method: 'GET',
        uri: uri,
        headers: headers,
        body: Uint8List(0),
        amzDate: '20240115T120000Z',
      );
      expect(canonical, contains('\nhost:[::1]:8182\n'));
      expect(
        r['Authorization'],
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
