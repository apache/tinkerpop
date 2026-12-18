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
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// How the driver handles each canned response of gremlin-socket-server
// (gremlin-tools/gremlin-socket-server, SocketServerConstants.java), as
// gremlin-python's tests/integration/driver/test_client_behavior.py checks
// it. docker compose sets GREMLIN_SOCKET_SERVER_URL.

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:test/test.dart';

import 'package:gremlin_dart/src/driver/client.dart';
import 'package:gremlin_dart/src/driver/connection.dart';
import 'package:gremlin_dart/src/driver/http_request.dart';
import 'package:gremlin_dart/src/driver/request_message.dart';
import 'package:gremlin_dart/src/driver/response_error.dart';
import 'package:gremlin_dart/src/structure/graph.dart';

const _singleVertex = 'server_single_vertex';
const _closeConnection = 'server_close_connection';
const _vertexThenClose = 'server_vertex_then_close';
const _failAfterDelay = 'server_fail_after_delay';
const _partialContentClose = 'server_partial_content_close';
const _slowResponse = 'server_slow_response';
const _malformedResponse = 'server_malformed_response';
const _noResponse = 'server_no_response';
const _emptyBody = 'server_empty_body';

// gremlin-socket-server reads the gremlin from a JSON request body
// (TestHttpGremlinHandler.extractGremlin), the request format of the other
// GLVs, and answers a GraphBinary body with 400. This interceptor sends the
// request as JSON; the responses are GraphBinary and are read as usual.
void _sendAsJson(HttpRequest request) {
  final message = request.body as RequestMessage;
  request.body = Uint8List.fromList(
    utf8.encode(jsonEncode({'gremlin': message.gremlin, 'g': message.g})),
  );
  request.headers['content-type'] = 'application/json';
}

Client _client(String url, {Duration? readTimeout}) => Client(
  url,
  ConnectionOptions(interceptors: [_sendAsJson], readTimeout: readTimeout),
);

final _isConnectionException = throwsA(isA<ConnectionException>());

Future<void> _expectSingleVertex(Client client) async {
  final results = await client.submit(_singleVertex);
  expect(results.items, [isA<Vertex>()]);
}

void main() {
  final url = Platform.environment['GREMLIN_SOCKET_SERVER_URL'];
  if (url == null) {
    throw StateError(
      'GREMLIN_SOCKET_SERVER_URL is not set; run the integration tests '
      'through docker compose (mvn verify -f tinkubator/gremlin-dart/pom.xml)',
    );
  }

  group('gremlin-socket-server', () {
    late Client client;

    setUp(() => client = _client(url));
    tearDown(() => client.close());

    test('a single vertex is returned', () async {
      await _expectSingleVertex(client);
    });

    test('a close before the response is a ConnectionException', () async {
      await expectLater(
        client.submit(_closeConnection),
        _isConnectionException,
      );
      await _expectSingleVertex(client);
    });

    test('a close after the response leaves the client usable', () async {
      final results = await client.submit(_vertexThenClose);
      expect(results.items, [isA<Vertex>()]);
      // The server closes the connection 2 s after the response.
      await Future<void>.delayed(const Duration(seconds: 3));
      await _expectSingleVertex(client);
    });

    test('an error status after a delay is a ResponseException', () async {
      await expectLater(
        client.submit(_failAfterDelay),
        throwsA(
          isA<ResponseException>()
              .having((e) => e.statusCode, 'statusCode', 500)
              .having((e) => e.serverMessage, 'serverMessage', 'Server error'),
        ),
      );
      await _expectSingleVertex(client);
    });

    test(
      'a close in the middle of the body is a ConnectionException',
      () async {
        await expectLater(
          client.submit(_partialContentClose),
          _isConnectionException,
        );
        await _expectSingleVertex(client);
      },
    );

    test('a slow response returns all of its results', () async {
      final results = await client.submit(_slowResponse);
      expect(results.items, [isA<Vertex>(), isA<Vertex>(), isA<Vertex>()]);
    });

    test('a malformed response is a FormatException', () async {
      await expectLater(
        client.submit(_malformedResponse),
        throwsA(isA<FormatException>()),
      );
      await _expectSingleVertex(client);
    });

    test(
      'no response is a ConnectionException after the read timeout',
      () async {
        final timed = _client(url, readTimeout: const Duration(seconds: 2));
        try {
          await expectLater(
            timed.submit(_noResponse),
            throwsA(
              isA<ConnectionException>().having(
                (e) => e.cause,
                'cause',
                isA<TimeoutException>(),
              ),
            ),
          );
          await _expectSingleVertex(timed);
        } finally {
          await timed.close();
        }
      },
    );

    test('an empty response body is a ConnectionException', () async {
      await expectLater(client.submit(_emptyBody), _isConnectionException);
      await _expectSingleVertex(client);
    });

    test('requests in flight when the server closes fail and the client '
        'recovers', () async {
      // Both expectations listen before either request fails; awaiting them
      // one after the other leaves the second future without a listener
      // when it fails, which the test reports as an uncaught error.
      await Future.wait([
        expectLater(client.submit(_closeConnection), _isConnectionException),
        expectLater(client.submit(_closeConnection), _isConnectionException),
      ]);
      await _expectSingleVertex(client);
    });
  });
}
