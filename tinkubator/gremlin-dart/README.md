<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->
# Dart Gremlin Language Variant

> **Experimental.** Gremlin-Dart is a [Tinkubator](../README.md) project at Stage 1: there is no release, the API
> may change at any time, and it is not officially supported by Apache TinkerPop. Use it for experimentation only.

[Apache TinkerPop™][tk] is a graph computing framework for both graph databases (OLTP) and graph analytic systems
(OLAP). [Gremlin][gremlin] is the graph traversal language of TinkerPop. It can be described as a functional,
data-flow language that enables users to succinctly express complex traversals on (or queries of) their application's
property graph.

Gremlin-Dart implements Gremlin within the Dart language and can be used with Dart 3.11 or later, including in Flutter
applications. It targets TinkerPop 4.x and connects to a [Gremlin Server][gs] or other TinkerPop-enabled graph system
over HTTP, using GraphBinary 4 (`application/vnd.graphbinary-v4.0`) as its serialization format.

Traversals are written with a native Dart DSL and sent to the server as `gremlin-lang` strings. The driver does not
include a parser for Gremlin strings, but `Client` can still submit a Gremlin string to the server as-is.

## Getting Started

Gremlin-Dart is not published to [pub.dev](https://pub.dev). To try it, add it to your `pubspec.yaml` as a path or
git dependency:

```yaml
dependencies:
  gremlin_dart:
    path: /path/to/tinkerpop/tinkubator/gremlin-dart
```

Then import the library, create a connection and a traversal source `g`, and write traversals:

```dart
import 'package:gremlin_dart/gremlin_dart.dart';

Future<void> main() async {
  final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
  final g = traversal().with_(conn);

  await g.addV('person').property('name', 'stephen').iterate();

  final names = await g.V().hasLabel('person').values('name').toList<String>();
  print(names);

  final people = g.V().hasLabel('person');
  while (await people.hasNext()) {
    print(await people.next<Vertex>());
  }

  await for (final name in g.V().values('name').toStream<String>()) {
    print(name);
  }

  await conn.close();
}
```

A traversal is read with `hasNext()`, `next()`, `nextN()`, `toList()`, `toSet()`, `iterate()` or `toStream()`; see
[Differences](#differences) for how they behave. A longer example is described in
[Application Examples](#application-examples).

## Connecting

`DriverRemoteConnection` connects to a single server at the URL it is given. The traversal source `g` is created
from it with `traversal().with_(conn)`, and `conn.close()` releases its HTTP connections:

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final g = traversal().with_(conn);
final count = await g.V().count().next<int>();
await conn.close();
```

`Cluster` spreads requests over several hosts with round-robin load balancing. A request goes to another host only
when no connection to the first one could be opened: the connection was refused, the host was not found, the
connect timeout expired or the TLS handshake failed. That host is then left out until a probe sent every reconnect
interval succeeds. Once a connection is open, nothing is resent. A failure after that point (the server closing the
connection during or after the upload, a read timeout) reaches the caller as a `ConnectionException`, because the
server may already have run the request, and the host stays in the rotation. `NoHostAvailableException` means no
host could be reached:

```dart
final cluster = Cluster.build()
    .addContactPoints(['host1', 'host2'])
    .port(8182)
    .create();

final g = traversal().with_(cluster.connect());
final count = await g.V().count().next<int>();
await cluster.close();
```

`ClusterBuilder` also sets the path, TLS, the reconnect interval, the result batch size, authentication and the
`ConnectionOptions` used for every host. Load balancing is always round-robin and cannot be configured.

## Common Imports

The library `package:gremlin_dart/gremlin_dart.dart` exports the traversal API (`traversal()`, `Anon`, `P`,
`TextP`, the tokens and the strategies), the structure types, and the driver classes, including `SslOptions`,
`HttpRequest`, `RequestInterceptor` and `Auth`. It is the only library to import: everything under the package's
`lib/src/` directory is internal and can change in any release. No other package is needed to write a request
interceptor:

```dart
import 'package:gremlin_dart/gremlin_dart.dart';
```

The library exports a class named `HttpRequest`, as `dart:io` does. A file that imports both hides one of them, for
example `import 'dart:io' hide HttpRequest;`.

## Configuration

`ConnectionOptions` configures `DriverRemoteConnection`, `Client` and, through `ClusterBuilder.options()`, `Cluster`:

| Option | Default | Description |
|---|---|---|
| `traversalSource` | `'g'` | The name of the traversal source on the server. |
| `headers` | `{}` | HTTP headers added to every request. |
| `auth` | `null` | `Auth.basic(...)` or `Auth.sigv4(...)`, run after `interceptors`; see [Request Interceptors and Authentication](#request-interceptors-and-authentication). |
| `interceptors` | `[]` | `RequestInterceptor` functions run in list order on every request. |
| `connectTimeout` | 5 seconds | Time allowed to open a connection, including the TLS handshake. Must be greater than zero. |
| `readTimeout` | `null` (no limit) | Longest wait for the next bytes of a response: the headers, then each part of the body. `null` or greater than zero. |
| `idleTimeout` | 180 seconds | Time an unused connection stays open. Must be greater than zero. |
| `maxConnections` | 128 | Most connections open to one host at a time; a request beyond it waits for a free one. At least 1. |
| `ssl` | `null` | `SslOptions`: trusted certificates, a client certificate and key, or skipping certificate verification. |
| `compression` | `Compression.deflate` | `Compression.deflate` asks the server to deflate each response (`Accept-Encoding: deflate`) and inflates it as it arrives; `Compression.none` asks for no compression. |
| `readLimits` | `GraphBinaryReadLimits()` | Bounds on each response; see [Read Limits](#read-limits). |
| `pdtRegistry` | `null` | A `PdtRegistry` that reads and writes provider-defined types as your own Dart types; see [Provider Defined Types](#provider-defined-types). |
| `enableUserAgentOnConnect` | `true` | Sends a `User-Agent` header such as `NotAvailable Gremlin-Dart.0.1.0 3.14.0 linux.<os version> x64`: the driver version, the Dart version, the operating system and its version, and the CPU architecture. |

Each `Client` and `DriverRemoteConnection`, and each host of a `Cluster`, keeps its own pool of HTTP connections, so
the limits apply per host. A connection goes back to
the pool once its response has been read to the end, whatever the status code; one whose response exceeds
`readTimeout`, cannot be decoded or goes past a read limit is closed instead. Gremlin Server ends each response
with HTTP trailing headers, which `dart:io` does not read, so a connection to Gremlin Server is closed after each
response rather than reused. `close()` closes every
connection: a request in flight ends with a
`ConnectionException`, and a request made afterwards throws a `StateError`.

`SslOptions` takes each of the trusted certificates, the client certificate and the private key either as PEM bytes
or as a file path, not both. A client certificate needs a private key and the other way round,
`privateKeyPassword` needs a private key, and `skipCertificateVerification: true` cannot be combined with trusted
certificates.

The `Client` and `DriverRemoteConnection` constructors and `ClusterBuilder.create()` check the settings
before they open any connection, and throw an `ArgumentError` naming the field that is wrong. The URL must be an
absolute `http` or `https` URL with a host and no fragment. A `ClusterBuilder` contact point must be a host name, an
IPv4 address or an IPv6 address in brackets (`[::1]`), with no scheme, port or path; the port and path are set with
`port()` and `path()`.

```dart
import 'package:gremlin_dart/gremlin_dart.dart';

final conn = DriverRemoteConnection(
  'https://localhost:8182/gremlin',
  ConnectionOptions(
    traversalSource: 'g',
    auth: Auth.basic('stephen', 'password'),
    ssl: SslOptions(trustedCertificatesPath: 'ca.pem'),
    readTimeout: Duration(seconds: 30),
  ),
);
```

### Read Limits

`GraphBinaryReadLimits` bounds what the driver accepts in a response before it reads, allocates or waits for the
bytes, so a malformed or oversized response fails instead of exhausting memory. Each limit must be at least 1:

| Limit | Default | What it bounds |
|---|---|---|
| `maxValueLength` | 64 MiB | Bytes of one String, BigInteger, BigDecimal unscaled value or Binary value. |
| `maxBulkedListLength` | 2^24 | Elements a bulked list or bulked set expands to, and the bulk of one result. |
| `maxCollectionLength` | 2^24 | Members of one List, Set, Map, BulkSet, Tree, Path, element property list or Graph vertex or edge list. |
| `maxNestingDepth` | 512 | Nesting of collections, maps and elements. |
| `maxDecodedValues` | 2^26 | Values decoded, each nested value counted once: per response in `submit()`, where a result with bulk b counts b, and per result in `stream()`. |
| `maxTopLevelValueBytes` | 1 GiB | Bytes of one result, its bulk included. |
| `maxResponseBytes` | 1 GiB | Bytes of the whole response body after it is inflated; it also caps the response storage the driver retains while streaming (see [Streaming](#streaming)). |

`maxValueLength` and `maxBulkedListLength` have the Java driver's defaults. The other limits are specific to
Gremlin-Dart: with the defaults it rejects a response that Java would read only when a collection has more than 2^24
members, the response decodes to more than 2^26 values, or its body is larger than 1 GiB. A response that goes past
a limit fails with a `FormatException` naming the limit, the value read and its offset, and the connection it came on
is closed rather than reused. To read larger responses, raise the limit that failed:

```dart
import 'package:gremlin_dart/gremlin_dart.dart';

final client = Client(
  'http://localhost:8182/gremlin',
  const ConnectionOptions(
    readLimits: GraphBinaryReadLimits(
      maxResponseBytes: 4 * 1024 * 1024 * 1024,
      maxDecodedValues: 1 << 28,
    ),
  ),
);
```

### Errors

A request that fails throws one of two exceptions:

* `ResponseException` when the server answers with an error status, either an HTTP status that is not 2xx or a
  failure status at the end of the results. It carries the `statusCode`, the server's `serverMessage` and, when the
  server names one, its `serverException`. The connection stays usable.
* `ConnectionException` when the server could not be reached or the response could not be read: a refused
  connection, an unknown host, a failed TLS handshake, a connect or read timeout, a reset, or a 2xx response with an
  empty body. It carries the `uri`, a `message` and the original error as `cause`.

A response the driver cannot decode, or one that goes past a [read limit](#read-limits), throws a
`FormatException`. Invalid settings throw an `ArgumentError` when the connection is created, as described above.

## Request Interceptors and Authentication

A `RequestInterceptor` is a function that receives each `HttpRequest` before it is sent and may change it. It can
replace the `method`, the `uri` and the `body`, and edit the `headers`. The `interceptors` option runs them in list
order, and a function may be `async`:

```dart
final conn = DriverRemoteConnection(
  'http://localhost:8182/gremlin',
  ConnectionOptions(
    interceptors: [
      (request) => request.headers['x-tenant'] = 'example',
    ],
  ),
);
```

Header names are case-insensitive. They are kept in lower case, and setting `Content-Type` replaces the driver's
`content-type` rather than adding a second header. The body starts as the `RequestMessage`. `serializeBody()` writes
it as GraphBinary, replaces the body with the bytes and returns them; an interceptor may also set the body to a
`Uint8List` of its own. After the interceptors, and again after `auth`, the driver checks the request and throws an
`ArgumentError` without sending it if the method is not a valid HTTP token, the URI is not an absolute `http` or
`https` URI with a host and no fragment, the body is not a `RequestMessage` or `Uint8List`, or a header name or value
is invalid. An exception thrown by an interceptor reaches the caller unchanged, and nothing is sent.

The `auth` option takes one more interceptor, which runs after all the others, so it sees the request as it will be
sent. `Auth` builds the two the driver provides. `Auth.basic` sends an HTTP `Authorization: Basic` header built from a
user name and password; a user name containing `:` is an `ArgumentError`.

You may use `Auth.sigv4` to sign requests with AWS Signature Version 4 for systems secured that way. Give it the
region and the service name that the system expects; neither may be empty and the service has no default. Credentials
come from a `StaticCredentialsProvider`, from your own `AwsCredentialsProvider`, or, when you pass none, from the
standard AWS environment variables through an `EnvironmentCredentialsProvider` created on the first request. Dart has
no AWS SDK credential chain, so profiles and instance roles need a provider of your own. The signature covers the
final body bytes, the `content-type` and `host` headers and the `x-amz-*` headers it adds:

```dart
final conn = DriverRemoteConnection(
  'https://host.example.com/gremlin',
  ConnectionOptions(
    auth: Auth.sigv4(
      region: 'service-region-1',
      service: 'service-name',
      credentials: EnvironmentCredentialsProvider(),
    ),
  ),
);
```

`ClusterBuilder.auth()` takes the same interceptor, for example `Cluster.build().auth(Auth.basic('stephen',
'password'))`.

## Traversal Strategies

`withStrategies()` adds strategies to the traversal source, and `withoutStrategies()` removes them by class.
Strategies are applied by the server: Gremlin-Dart sends each one with its configuration as part of the
`gremlin-lang` string.

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final g = traversal().with_(conn);
final partitioned = g.withStrategies(
  PartitionStrategy(
    partitionKey: 'partition',
    writePartition: 'a',
    readPartitions: ['a'],
  ),
);
await partitioned.addV('person').property('name', 'pat').iterate();

final unoptimized = g.withoutStrategies(CountStrategy);
final count = await unoptimized.V().count().next<int>();
await conn.close();
```

`withComputer()` runs a traversal on the server's graph computer. It adds a `VertexProgramStrategy` and takes the
same named parameters: `graphComputer`, `workers`, `persist`, `result`, `vertices`, `edges`, and a `configuration`
map for other graph computer settings. Without `graphComputer` it asks for the graph's default computer, as Java's
`withComputer()` does. A `configuration` key that repeats a named parameter throws an `ArgumentError`.

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final g = traversal().with_(conn);
final count = await g.withComputer(workers: 2).V().count().next<int>();
await conn.close();
```

The OLAP steps `connectedComponent()`, `pageRank()`, `peerPressure()` and `shortestPath()` take their options
through `with_()`. Their keys are constants of `ConnectedComponent`, `PageRank`, `PeerPressure` and `ShortestPath`,
with lowerCamel names and the same strings as the other GLVs: `ConnectedComponent.component`, `.edges` and
`.propertyName`; `PageRank.edges`, `.propertyName` and `.times`, and the same for `PeerPressure`; `ShortestPath.target`,
`.edges`, `.distance`, `.maxDistance` and `.includeEdges`.

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final g = traversal().with_(conn);
final paths = await g
    .withComputer()
    .V()
    .shortestPath()
    .with_(ShortestPath.target, Anon.hasId(6))
    .toList<Path>();
await conn.close();
```

## Transactions

On a graph that supports transactions, start one from the connection and use the traversal source it returns:

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final tx = conn.tx();
final gtx = await tx.begin();
await gtx.addV('person').property('name', 'pat').iterate();
await tx.commit();
await conn.close();
```

`begin()` sends `g.tx().begin()` once. Calling it again on an open transaction sends nothing and returns another
traversal source bound to the same transaction. A transaction is used once: after `commit()`, `rollback()`, `close()`
or a failed `begin()`, `begin()` throws a `StateError`. Call `conn.tx()` for a new transaction.

`tx.commit()` saves the changes and `tx.rollback()` discards them. If the server rejects either, it throws a
`ResponseException` and the transaction stays open, so you can retry or roll back.

`tx.close()` rolls back an open transaction, as the other Gremlin drivers do, and does nothing on a closed one.
`onClose(TransactionCloseBehavior.commit)` makes it commit instead, and `TransactionCloseBehavior.manual` makes it
throw a `StateError` while the transaction is open.

Transactions belong to the traversal API. `RemoteConnection`, `DriverRemoteConnection` and `ClusterRemoteConnection`
have no `commit()` or `rollback()`; use the `Transaction` that `tx()` returns. `ClusterRemoteConnection.tx()` pins
the transaction to one host, and `Cluster.close()` rolls back any transaction still open.

With the driver API, send the transaction scripts through a `Client` yourself. The server returns the transaction ID
in the result of `g.tx().begin()`; pass it on every later request, including the one that ends the transaction:

```dart
final client = Client('http://localhost:8182/gremlin');
final begun = await client.submit('g.tx().begin()');
final inTx = RequestOptions(transactionId: begun[0]['transactionId'] as String);
await client.submit("g.addV('person').property('name', 'pat')", requestOptions: inTx);
await client.submit('g.tx().commit()', requestOptions: inTx);
await client.close();
```

### Managed Transaction Blocks

`executeInTx()` on a traversal source runs a block of work in a new transaction. It begins the transaction, passes
the transaction-bound source to the block, commits when the block completes, and returns the block's value:

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final g = traversal().with_(conn);
await g.executeInTx((gtx) async {
  await gtx.addV('person').property('name', 'jorge').iterate();
  await gtx.addV('person').property('name', 'josh').iterate();
});
final count = await g.executeInTx((gtx) => gtx.V().count().next<int>());
await conn.close();
```

The transaction runs exactly once, with no retry. If the block throws, the transaction is rolled back and the
block's error is rethrown with its stack trace. If the commit fails, a rollback is attempted and the commit error is
rethrown. A rollback that fails during this cleanup is discarded: it never replaces the first error, and the driver
does not log it. On a source without a remote connection, `executeInTx()` throws the `StateError` that `tx()` throws.

## GValue Parameterization

A `GValue` passes a step argument as a named parameter: the gremlin text carries the name, and the request carries
the value in its `parameters` field.

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final g = traversal().with_(conn);
final names = await g.V(GValue('id', 1)).values('name').toList();
final young = await g.V().has('age', P.lt(GValue('age', 30))).toList();
await conn.close();
```

`gremlinLang.parameters` holds the names and values a traversal uses, including those of its child traversals, and
cannot be modified. Each of these throws an `ArgumentError` when the step is added, and leaves the traversal
unchanged:

- a name that is not an identifier (a letter, `_` or `$`, then letters, digits, `_` or `$`);
- a name used again with a different value. Values compare by type as well as value, so `1` and `1.0` differ, and
  lists, maps and sets compare element by element;
- a value that cannot be sent, or a `GValue` inside a `GValue`;
- a `GValue` passed to `coin`, `constant`, `from` or `to(target)`, where the grammar takes no variable;
- a `GValue` passed to a `TextP` predicate whose value is not a `String`.

The server rejects a name that is a Gremlin keyword, such as `min`, with a parse error.

## Submitting Scripts

To send a Gremlin string instead of using the DSL, use `Client`. Parameters are sent to the server with the script:

```dart
final client = Client('http://localhost:8182/gremlin');
final results = await client.submit('g.V().has("name", n)', parameters: {'n': 'marko'});
await client.close();
```

`submit()` returns a `ResultSet` whose `items` hold the results. Its `attributes` hold the transaction id when the
response carries one. An error status from the server is thrown as a `ResponseException` (see [Errors](#errors)).

### Per Request Settings

`RequestOptions` sets the traversal source, parameters, language, timeout in milliseconds, batch size,
bulking, `materializeProperties` and transaction id of a single `Client` request:

```dart
final client = Client('http://localhost:8182/gremlin');
final results = await client.submit(
  'g.V().values("name")',
  requestOptions: RequestOptions(timeoutMillis: 5000, batchSize: 64),
);
await client.close();
```

When `RequestOptions.parameters` and the `parameters:` argument of `submit()` or `stream()` are both given, the
driver sends one map of parameters, and the argument's value wins for a key that both contain.

For a traversal, `with_()` on the traversal source, or an `OptionsStrategy` given to `withStrategies()`, sets the
same kind of settings. The driver sends these keys as fields of the request, a later value winning for a key set
more than once:

| Key | Value |
|---|---|
| `timeoutMillis` | an `int`, `GInt` or `GLong` of 0 or more |
| `batchSize` | an `int`, `GInt` or `GLong` from 1 to 2147483647 |
| `materializeProperties` | `'tokens'` or `'all'` |
| `bulkResults` | a `bool`; the driver sends `true` when no value is set |
| `language` | a non-empty `String`, such as `'gremlin-groovy'` |

A value of the wrong type or out of range throws an `ArgumentError` before anything is sent. `multilabel` and
`singlelabel` take any value and are written into the gremlin text as `.with("multilabel")` and
`.with("singlelabel")`. Every other key is accepted and dropped: it is neither sent nor written into the gremlin
text, as in the other Gremlin drivers.

```dart
final conn = DriverRemoteConnection('http://localhost:8182/gremlin');
final g = traversal().with_(conn);
final names = await g
    .with_('timeoutMillis', 5000)
    .V()
    .values('name')
    .toList<String>();
await conn.close();
```

A provider option reaches the server through a provider strategy class: a `TraversalStrategy` subclass with a
`strategyName` and a `configuration`, which the driver writes as `new Name(key:value)` in `withStrategies()`, the
way a strategy class of the other Gremlin drivers carries it:

```dart
import 'package:gremlin_dart/gremlin_dart.dart';

class ProviderStrategy extends TraversalStrategy {
  ProviderStrategy(int k)
    : super(strategyName: 'ProviderStrategy', configuration: {'k': k});
}

// Sends g.withStrategies(new ProviderStrategy(k:1)).V()
GraphTraversal withProviderOption(GraphTraversalSource g) =>
    g.withStrategies(ProviderStrategy(1)).V();
```

## Domain Specific Languages

A Domain Specific Language (DSL) adds steps named for an application's domain to Gremlin. In Gremlin-Dart a DSL is a
set of extension methods: an `extension` on `GraphTraversalSource` holds the start steps, an `extension` on
`GraphTraversal` holds the steps that chain after others, and a class of static methods spawns anonymous traversals
that begin with a DSL step, as `Anon` does for the standard steps. Each DSL step is built from standard steps, so the
server receives ordinary Gremlin. The social DSL below works on the "modern" toy graph:

```dart
import 'package:gremlin_dart/gremlin_dart.dart';

extension SocialTraversalSourceDsl on GraphTraversalSource {
  GraphTraversal persons([List<String> names = const []]) {
    final traversal = V().hasLabel('person');
    return names.isEmpty ? traversal : traversal.has('name', P.within(names));
  }
}

extension SocialTraversalDsl on GraphTraversal {
  GraphTraversal knows(String personName) =>
      out('knows').hasLabel('person').has('name', personName);

  GraphTraversal createdAtLeast(int number) =>
      outE('created').count().is_(P.gte(number));
}

class Social {
  Social._();

  static GraphTraversal _start() => GraphTraversal(null, null, GremlinLang());

  static GraphTraversal createdAtLeast(int number) =>
      _start().createdAtLeast(number);
}

Future<void> query(GraphTraversalSource g) async {
  final friend = await g.persons(['marko']).knows('josh').toList();
  final creators = await g
      .persons()
      .where(Social.createdAtLeast(2))
      .values('name')
      .toList<String>();
}
```

The extensions apply wherever their library is imported. [`example/dsl.dart`](example/dsl.dart) is the complete
example.

## Differences

Gremlin-Dart follows canonical Gremlin closely. Most of its differences are forced by the Dart language:

* **Anonymous traversals** use `Anon` instead of `__`, because identifiers beginning with `_` are private in Dart:
  `g.V().repeat(Anon.out('knows')).times(2)`.
* **Each step has one name, Java's**, except the three that are Dart keywords, which take a trailing underscore:
  `in_()`, `is_()` and `with_()`. So the traversal source is created with `traversal().with_(conn)`. The predicate
  connectives keep their names too: `P.gt(1).and(P.lt(3))`, `P.not(P.eq(1))` and
  `TextP.containing('a').or(TextP.endingWith('b'))`.
* **Deprecated API.** `label()` on a traversal and `ProductiveByStrategy` carry `@Deprecated` with Java's message,
  so the analyzer reports `deprecated_member_use` where you use them. Java also deprecates `match()` with traversals
  and `valueMap()` with a leading `bool`; Dart has one `match()` and one `valueMap()` for every form, so their
  documentation names the deprecated form instead.
* **Steps change the traversal they are called on** and return it, as in the other GLVs: after
  `final t = g.V(); t.has('name', 'marko');`, `t` renders `g.V().has('name','marko')`. To build two traversals from a
  shared start, call `clone()` and extend the copy. A step added after a terminal step throws a `StateError`.
* **Tokens are Dart enums with lowerCamel members**, where the other GLVs spell Java's names: `T.id`, `Order.desc`,
  `Direction.out`, `Direction.in_`, `Direction.both`, `Column.values_`, `GType.int`, `GType.bigDecimal`,
  `GType.dateTime` and `GType.null_`. A member takes an underscore only where Dart rejects the name: `in` and `null`
  are keywords, and an enum cannot declare a member named `values`. `Direction.from` and `Direction.to` are the same
  values as `Direction.out` and `Direction.in_`, as in Java. A token is sent under its Java name, so `GType.int` sends
  `GType.INT` and `Direction.from` sends `Direction.OUT`. `WithOptions` and `IO` are classes of constants:
  `WithOptions.tokens`, `IO.reader`.
* **Terminal steps are asynchronous.** `hasNext()`, `next()`, `nextN(n)`, `toList()`, `toSet()` and `iterate()` return
  a `Future`, and `toStream()` returns a `Stream`. All but `hasNext()` and `iterate()` take a type argument for the
  result type, as in `next<int>()` and `toStream<String>()`; a result that is not of that type throws a `TypeError`
  (an error event in a stream), and the results after it stay available. A traversal's results are read once: the
  first terminal step sends the request, and the next ones read on from where the last one stopped, with a traverser
  of bulk 3 read as three results. `next()` throws a `StateError` when no result is left, as Java's throws
  `NoSuchElementException`, so test with `hasNext()` first; `nextN(n)`, Java's `next(int)` under another name because
  Dart has no overloads, returns up to `n` results, an empty list at the end. `iterate()` called first sends the
  traversal with `discard()` appended, so no results come back; the traversal itself does not change. `toStream()`
  must be the first terminal step: it sends the request when the stream is listened to, the stream can be listened to
  once, and every other terminal step on the traversal then throws a `StateError`. A server or transport error is
  thrown by the call that met it and again by every later terminal step. A type parameter named `T` in your own code
  hides the token `T`, so there import the library with a prefix and write the token through it:
  `import 'package:gremlin_dart/gremlin_dart.dart' as gd;` and `gd.T.id`.
* **Varargs steps take a fixed number of positional arguments, or a List.** Dart has no varargs, so a step that takes
  Java varargs declares a fixed number of optional positional parameters. On `GraphTraversalSource`, `V()` and `E()`
  take up to 6 ids, `union()` and `withStrategies()`/`withoutStrategies()` up to 4, `addV()` one label and `inject()`
  up to 30 values. For more, pass one `List` instead: `g.V([1, 2, 3, 4, 5, 6, 7])` sends `g.V(1,2,3,4,5,6,7)`, as Java
  unrolls a collection passed to a varargs parameter. On `GraphTraversal`, `V()` and `E()` take 6 ids, `and()` and
  `or()` 4 traversals, `property()` 8 arguments, and `out()`, `in_()`, `both()`, `outE()`, `inE()`, `bothE()`,
  `hasId()`, `hasKey()`, `hasLabel()`, `hasValue()`, `dedup()`, `addLabel()` and `dropLabel()` 3, and `addV()` one
  label, so several labels go in one `List`: `g.addV(['a', 'b'])` sends `g.addV('a','b')`; `to()` and `toE()` take a
  direction and 3 labels, and a `List` after the direction is spread: `to(Direction.out, ['a', 'b', 'c', 'd'])`.
  `select()`, `propertyMap()`, `elementMap()` and `valueMap()` take 4 arguments, `values()`, `properties()` and
  `concat()` 3, and `project()` a key and 3 more; a `List` is spread after a `Pop` in `select()`, after the boolean in
  `valueMap()` and after the first key in `project()`: `select(Pop.last, ['a', 'b', 'c', 'd'])`. `union()` and
  `coalesce()` take 4 traversals and `match()` 6, `as()` and `cap()` a label and 2 more, and a `List` after the first
  label is spread: `as('a', ['b', 'c', 'd'])`. `match()` with a `String` query, on `GraphTraversalSource` as on
  `GraphTraversal`, takes only a params map. `inject()`, `hasValue()`, `has()`, `property()`, `option()` and `with_()`
  never spread a `List`, because there a list is one value: `g.inject([1, 2])` sends `g.inject([1,2])`. Each `Anon`
  method takes the arguments of the `GraphTraversal` step it starts, except that `propertyMap()` and `elementMap()`
  take one argument, `valueMap()` two and `cap()` a key and one more, so pass the keys as one `List`:
  `Anon.valueMap(true, ['a', 'b'])` sends `__.valueMap(true,'a','b')`. An argument left out is not sent, and an
  explicit `null` is sent as `null`: `g.addV(null)` sends `g.addV(null)`, not `g.addV()`.
* **Provider-defined types are `CompositePdt`, `PrimitivePdt` and `PdtRegistry`**, where the other GLVs spell
  `CompositePDT`, `PrimitivePDT` and `PDTRegistry`, because Dart capitalizes an acronym of more than two letters as
  a word (see [Provider Defined Types](#provider-defined-types)).
* **A `Vertex` passed to `from()` or `to()`** is sent as `__.V(id)`, as Java does.
* **Predicates compare by value.** `P` and `TextP` implement `==` and `hashCode` on the operator and the operands,
  and an operand's type counts, as in Java: `P.gt(1) == P.gt(1)`, but `P.gt(1) != P.gt(1.0)`. A `TextP` is a `P`. The
  `TextP` text factories (`containing()`, `startingWith()`, `endingWith()` and their negations) take a `String`, a
  `GValue<String>` or an anonymous traversal, `regex()` and `notRegex()` a `String` or a `GValue<String>`; any other
  value throws an `ArgumentError`.
* **Numeric types.** Dart has a single `int` and `double`, so use `GInt`, `GLong`, `GShort`, `GByte`, `GFloat`,
  `GDouble`, `GDecimal` and `GChar` when the exact Gremlin type matters. These wrappers are equal when they have the
  same class and value.
* **BigDecimal, char and Duration values.** `GDecimal.parse('0.05')` builds a `BigDecimal` with the digits and scale
  of its string, as Java's `new BigDecimal(String)` does, and throws a `FormatException` for a malformed string.
  `GChar` holds one Java `char`, so a code point above 0xFFFF or a surrogate throws an `ArgumentError` when the step
  is added. A Dart `Duration` is sent as a Gremlin `Duration`; Dart keeps microseconds, so use `GDuration(seconds, nanos)`
  for nanoseconds below that precision (see [Serialization](#serialization)).
* **A `DateTime` read from the server is in UTC.** A Dart `DateTime` is either UTC or local time and has no offset,
  so a `DateTime` with an offset is read as the UTC `DateTime` of the same instant, and a `DateTime` is written with
  offset 0. Use `GDateTime` to keep the offset (see [Serialization](#serialization)).
* **`with_()` drops an unknown key.** On the traversal source, `with_()` checks the value of each request key it
  sends (`timeoutMillis`, `batchSize`, `materializeProperties`, `bulkResults`, `language`) and throws an
  `ArgumentError` for a wrong one. Any other key except `multilabel` and `singlelabel` is neither sent nor written into
  the gremlin text (see [Per Request Settings](#per-request-settings)).
* **GraphBinary only.** The driver reads and writes GraphBinary 4 and nothing else: there is no GraphSON serializer
  and the serializer cannot be replaced.
* **Round-robin load balancing only.** Java's `Cluster` takes a pluggable `LoadBalancingStrategy`. `Cluster` here
  always uses round-robin, because a strategy interface would expose the driver's host and connection internals.
* **No public `Connection` or SigV4 signer.** As in the JavaScript and Python drivers, the connection is internal to
  `Client`, and SigV4 signing is available only as the interceptor `Auth.sigv4()` returns.
* **`HttpRequest` shares its name with the server-side `HttpRequest` of `dart:io`**, because Java and JavaScript use
  that name. A file that imports both hides one of them (see [Common Imports](#common-imports)).

## Limitations

Gremlin-Dart has no release and is not published to pub.dev. It does not parse Gremlin strings, so a Gremlin string can
only be sent to the server with `Client`. It supports GraphBinary 4 over HTTP only. The driver never resends a request:
a request that fails, for example with an HTTP 503 or a connection error, throws to the caller, as in every official
Gremlin language variant.

## Application Examples

[example/basic.dart](example/basic.dart) connects to the server at `GREMLIN_SERVER_URL` (by default
`http://localhost:8182/gremlin`), reads people and their names, runs an anonymous traversal inside `repeat()`, and
reads results from a stream. Run it from `tinkubator/gremlin-dart` against a server that holds the modern graph:

```bash
GREMLIN_SERVER_URL=http://localhost:8182/gremlin dart run example/basic.dart
```

`mvn verify` runs it against the test server after the feature tests (see [Building and Testing](#building-and-testing)).

## Provider Defined Types

A provider-defined type (PDT) is a value type of a graph provider that GraphBinary carries as a type name and either
a map of fields (a CompositePDT) or a string (a PrimitivePDT). Gremlin-Dart reads one as a `CompositePdt`, with its
`name` and an unmodifiable `fields` map, or as a `PrimitivePdt`, with its `name` and string `value`, and writes those
types back unchanged.

A `PdtRegistry` passed as `ConnectionOptions.pdtRegistry` reads and writes a PDT as your own Dart type instead.
`register()` adds a composite type and `registerPrimitive()` a primitive one:

```dart
import 'package:gremlin_dart/gremlin_dart.dart';

final class Point {
  final int x;
  final int y;
  Point(this.x, this.y);
}

final class Uint8 {
  final int value;
  Uint8(this.value);
}

final registry = PdtRegistry()
  ..register<Point>(
    'Point',
    fromFields: (fields) => Point(fields['x'] as int, fields['y'] as int),
    toFields: (point) => {'x': point.x, 'y': point.y},
  )
  ..registerPrimitive<Uint8>(
    'Uint8',
    parse: (value) => Uint8(int.parse(value)),
    format: (uint8) => '${uint8.value}',
  );

final client = Client(
  'http://localhost:8182/gremlin',
  ConnectionOptions(pdtRegistry: registry),
);
```

A PDT whose name is registered is read through its adapter, after any PDTs among its fields, so `fromFields` sees
your types; a name with no adapter is read as a `CompositePdt` or a `PrimitivePdt`. A value is written through an
adapter when its `runtimeType` is exactly the registered type: an instance of a subclass, or of a class implementing a
registered interface, is not matched. A value with neither a GraphBinary type nor an adapter throws an
`ArgumentError` when the request is written.

Registration throws an `ArgumentError` and leaves the registry unchanged when the name is empty or already
registered, when the type is already registered, or when the type is `Object`, `Never` or a subtype of a type
Gremlin-Dart writes itself (`bool`, `num`, `String`, `BigInt`, `DateTime`, `Duration`, `Iterable`, `Map`,
`UuidValue`, the graph structure types, the `G` wrappers, the token enums, `CardinalityValue`, `CompositePdt` and
`PrimitivePdt`), whose adapter could never be used. Give the type argument explicitly: a `fromFields` that returns its
argument makes the type `Map<String, dynamic>`, which is rejected. An adapter callback that throws while a request is
written gives an `ArgumentError`, and nothing is sent. One that throws while a response is read gives a
`FormatException('PDT adapter for <name> failed: <error>')` for that response. A PDT on the wire whose name is not a
non-empty string, whose fields are not a map with string keys or whose primitive value is not a string is also a
`FormatException`.

A step argument that is a PDT is written into the Gremlin text as Java's `GremlinLang` writes it: a `CompositePdt` as
`PDT('Point',['x':1,'y':2])` and a `PrimitivePdt` as `PDT('Uint8','5')`. A traversal source from
`traversal().with_(DriverRemoteConnection(url, ConnectionOptions(pdtRegistry: registry)))`, or from a transaction of
that connection, writes a value of a registered type the same way through its adapter, so `g.inject(Point(1, 2))` is
sent as `g.inject(PDT('Point',['x':1,'y':2]))`. An anonymous traversal (`Anon`) has no registry, so a registered
value inside one throws an `ArgumentError`; pass a `CompositePdt` or a `PrimitivePdt` there instead.

## Serialization

Gremlin-Dart reads and writes GraphBinary 4 only. Every request is sent with `Content-Type` and `Accept` set to
`application/vnd.graphbinary-v4.0`, and the serializer cannot be replaced. GraphSON is not supported.

These GraphBinary types map to Dart types without losing a value:

| GraphBinary type | Read as | Written from |
|---|---|---|
| `char` | `GChar` | `GChar` |
| `Duration` | `Duration` when it holds the value exactly, otherwise `GDuration` | `Duration`, `GDuration` |
| `DateTime` | a UTC `DateTime` when it holds the value exactly, otherwise `GDateTime` | `DateTime`, `GDateTime` |

A `char` is 1 to 4 UTF-8 bytes on the wire; a malformed sequence is a `FormatException`. A Dart `Duration` holds
microseconds up to 2^63 - 1 of them, and a `DateTime` holds microseconds within 100,000,000 days of 1970-01-01 UTC.
A value with nanoseconds below a microsecond, or beyond those ranges, is read as `GDuration(seconds, nanos)` or
`GDateTime(year, month, day, nanoOfDay, offsetSeconds)`, never truncated. Both check Java's ranges and throw an
`ArgumentError` naming the field: `nanos` in 0..999999999, `year` in -999999999..999999999, a `day` that exists in
the month, `nanoOfDay` below 86400000000000 and `offsetSeconds` in -64800..64800. A value outside them on the wire is a
`FormatException`.

A `DateTime` read from the server is the UTC `DateTime` of the same instant, and its offset is dropped:
`2024-01-01T10:00:00+02:00` is read as `DateTime.utc(2024, 1, 1, 8)`. A `DateTime` is written with offset 0. Only a
`GDateTime` keeps its offset, both when read and when written.

A `Vertex` or an `Edge` is read with every label it has on the wire, in wire order, and none when the list is empty;
a vertex property reads the first label as its key, and a vertex property with no label is a `FormatException`. The
writer writes every label, an empty set as an empty list. `Element.labels` is an
unmodifiable copy of the labels the element was built with, in their order: `Vertex(1, labels: ['person', 'employee'])`,
`Edge(7, outV, inV, labels: ['knows'])` and `VertexProperty(11, 'name', 'marko')`, whose label is its key. The
deprecated `label` is the first label, or `''` when there is none, as Java's `label()` returns.

### Streaming

`Client.stream()` returns a `Stream` of results, and a remote traversal reads its results from such a stream, which
`toStream()` hands to the caller (see [Differences](#differences)). The driver decodes each result as soon as its
bytes arrive, so the first results reach the caller while the server is still sending the rest:

```dart
final client = Client('http://localhost:8182/gremlin');
await for (final name in client.stream('g.V().values("name")')) {
  print(name);
}
await client.close();
```

A result of a bulked response is one `Traverser` with its bulk, which a remote traversal reads as that many results.
When the server reports a failure after some results, those results stay delivered and the stream ends with a
`ResponseException`. Cancelling the subscription before the end of the response closes its connection instead of
reading the rest. `submit()` reads the same results to the end and returns them all.

While the subscriber is paused, the driver stops reading from the socket once it holds 1 MiB of unread response
bytes. The response storage it retains is then at most `maxResponseBytes` + 1 MiB + 264192 bytes:

* up to 1 MiB of unread bytes, in blocks the driver allocates and owns;
* up to `maxResponseBytes` for the part of a chunk from `dart:io` that did not fit in that 1 MiB, kept until it fits;
* up to 264192 bytes of inflated output from one 256-byte slice of a deflated body, 1032 times the slice at
  deflate's largest expansion.

On top of that comes the chunk `dart:io` is delivering. `dart:io` allocates it and chooses its size before the driver
sees it, so the driver does not cap it: an 8 MiB response over loopback arrived in chunks of up to about 3.8 MB.
`maxResponseBytes` caps the retained terms. A response whose chunks hold more bytes in total than `maxResponseBytes`
fails, and a chunk whose backing buffer is larger than `maxResponseBytes` (`dart:io` can deliver a small view of a large
buffer) is not kept after it is delivered: the driver copies the bytes it still needs. The result being decoded is
bounded separately, by `maxTopLevelValueBytes` and `maxDecodedValues` (see [Read Limits](#read-limits)).

## Building and Testing

Gremlin-Dart is not part of the main TinkerPop Maven build, so its Maven commands are run with `-f` from the root of
the repository. The module needs a local `4.0.0-SNAPSHOT` build of the TinkerPop modules it uses. Build them first
from the repository root:

```bash
mvn clean install -DskipTests -pl gremlin-server,gremlin-test,gremlin-language,gremlin-tools/gremlin-socket-server -am
```

This also builds the Gremlin Server test Docker image that `mvn verify` uses, and the `gremlin-socket-server` jar that
its socket server image is built from. The build fails early if the version in
`tinkubator/gremlin-dart/pom.xml` differs from the version of the root `pom.xml`.

The unit tests need only the Dart SDK:

```bash
cd tinkubator/gremlin-dart
dart pub get
dart test test/unit/
```

`test/unit/CHECKLIST.md` lists the behaviors the unit tests must cover (strategies, tokens and predicates, graph
elements and paths, `ResultSet`, `RequestMessage`) and names the test of each.

To print the line coverage of `lib/` by the unit tests (there is no threshold):

```bash
dart run coverage:test_with_coverage --out .dart_tool/coverage -- test/unit
dart run tool/coverage_summary.dart .dart_tool/coverage/lcov.info
```

`test/unit/readme_snippets_test.dart` checks the Dart examples in this README. It writes every `dart` code block to
`.dart_tool/readme_snippets/` and runs `dart analyze --fatal-infos` on the files. A block without an `import` or a
`main` function is placed in an `async` function, with `g` and `conn` declared for it.

The feature tests run the scenarios from `gremlin-test` against a running Gremlin Server. They use the traversals in
`test/feature/gremlin.dart`, which is generated from the `.feature` files by `build/generate.groovy` and the
`DartTranslateVisitor` in `src/main/java`. After changing the feature files or the translator, regenerate it:

```bash
mvn generate-test-sources -f tinkubator/gremlin-dart/pom.xml
```

`DartTranslateVisitor` throws a `TranslatorException` for the Gremlin that Dart cannot express yet, listed with a
reason and an owner in its `Unsupported` enum. For a scenario that uses one, `build/generate.groovy` writes a
placeholder that throws `UnsupportedError` with that reason, and lists the scenario in `generatedPlaceholders`.
A varargs call with more arguments than the Dart step takes positionally is written in the List form, and when the
step does not spread a List (`inject()`, `hasValue()`, `property()`) the generation fails and names the scenario.
`test/unit/placeholders_test.dart` fails when a placeholder is neither skipped by one of the standard tags below nor
owned by a change that adds the missing API. `mvn test -f tinkubator/gremlin-dart/pom.xml` also runs the translator's
Java tests in `src/test/java`.

The render corpus checks the traversal API against Java's. `src/test/resources/java-overloads.tsv` lists every public
overload of `GraphTraversal`, `GraphTraversalSource` and `__` and every public static factory of `P` and `TextP`, and
`JavaOverloadListTest` fails when the Java API no longer matches it; the current list is then written to
`target/java-overloads.actual.tsv`. Each listed overload has either a row in `src/test/resources/render-corpus.tsv`,
with the gremlin Dart must send and Java's gremlin for the same call, or a row in `src/test/resources/exclusions.tsv`.
A permanent exclusion gives the evidence that no request can carry the overload; a temporary one names the JIRA issue
(TINKERPOP-<n>) whose work removes it. `test/unit/render_corpus_test.dart` renders each corpus row's Dart call, checks the rendering and the
parameters it uses, and checks
that every overload has exactly one corpus row or exclusion. It also analyzes `test/fixtures/excluded_overloads.dart`,
which calls the excluded shapes Dart's types reject, and expects one error per call. `DartRenderCorpusTest` parses the
Dart and the Java gremlin of every corpus row, with the row's parameters bound as gremlin-server binds them, and checks
that both build the same traversal. The `__` rows and their
Dart calls (`test/unit/anon_corpus_cases.dart`) are generated from the `GraphTraversal` rows by
`dart run tool/gen_anon_corpus.dart`, which wraps each call as `g.inject(1).map(__.step(...))` (for the steps whose
`Anon` method takes fewer arguments, it wraps the overload's `-list` row instead), and the Dart test fails
when either file differs from a fresh run; edit the `GraphTraversal` rows or `exclusions.tsv` and run it again.

The token lists check the tokens and strategies the same way. `src/test/resources/java-tokens.txt` lists the constants
of the token enums the grammar uses, the public static String fields of `WithOptions`, `IO` and the OLAP token classes,
and the grammar's rule names; `src/test/resources/java-strategies.txt` lists the strategies Java registers by name and
their configuration keys. `JavaTokenListTest` fails when either list no longer matches Java, and writes the current
list to `target/`. `test/unit/token_parity_test.dart` maps each entry to its Dart token, constant, method or strategy, or
finds it in `exclusions.tsv`, in rows of the same columns.

To run all of the tests, including the feature tests and the example, against Gremlin Server in Docker:

```bash
mvn verify -f tinkubator/gremlin-dart/pom.xml
```

This starts a test server on port 45940 and `gremlin-socket-server` on port 45943 with `docker compose` and, in a
`dart:3.14` container, runs
`dart format --output=none --set-exit-if-changed lib test example tool`, `dart analyze --fatal-infos`, the unit
tests, the coverage commands above (they only report: a failure to collect coverage prints a notice and does not fail
the run), the integration tests in `test/integration`, the feature tests and `example/basic.dart` (set `DART_VERSION` to
use another Dart image tag). The feature tests run twice: the second run sets `PARAMETERIZE=true`, which passes each
scenario parameter as a `GValue` so that it is sent in the request's parameters (a `P` or `TextP` parameter is passed
as it is), and logs how many requests carried parameters. A file that `dart format` would change, or any analyzer error, warning or info, fails the
run, so format the code with `dart format lib test example tool` before committing. The `dart` job of the GitHub
Actions build runs the same command. Do not run it at the same time as another GLV's integration tests,
because they all use the same ports and the tests change the server's graphs.

To run the integration or feature tests against a server you started yourself, set `GREMLIN_SERVER_URL`, and for the
integration tests also `GREMLIN_SOCKET_SERVER_URL`:

```bash
GREMLIN_SERVER_URL=http://localhost:45940/gremlin GREMLIN_SOCKET_SERVER_URL=http://localhost:45943/gremlin \
  dart test test/integration/
GREMLIN_SERVER_URL=http://localhost:45940/gremlin dart test test/feature/ --timeout=120s
```

The integration tests fail when `GREMLIN_SERVER_URL` or `GREMLIN_SOCKET_SERVER_URL` is not set.
`test/integration/driver_behavior_test.dart` checks how the driver handles each canned response of
`gremlin-socket-server` (a close before or during the response, an error status, a malformed or empty body, a slow
response, no response) and that the client is usable afterwards.

The unit test `test/unit/graphbinary/model_test.dart` reads every `*-v4.gbin` fixture in gremlin-test and compares it
with its Dart value in `test/unit/graphbinary/model.dart`, then writes that value and compares the bytes. The fixtures
whose value has no Dart type that keeps the difference (Byte, Short and Float, Long ids, typed nulls, bulked lists and
the ordered map) are only read; the comment on each entry names the reason. The GraphBinary tests read the fixtures
from `IO_TEST_DIRECTORY` when it is set, as the other GLVs' model tests do, then from `GREMLIN_TEST_GRAPHBINARY`
(which docker compose sets), else from the gremlin-test source tree.

If `GREMLIN_SERVER_URL` is not set and no server is listening on `http://localhost:45940/gremlin`, the feature tests
are reported as skipped.

A scenario is also reported as skipped when it has one of the tags that every official GLV skips
(`@AllowNullPropertyValues`, `@MultiLabelDefault`, `@StepWrite`, `@DataGeometry`), or when the registry in
`test/feature/ignores.dart` lists it or one of its tags. Each registry entry records the failure the scenario showed
and why it is skipped, and `test/unit/ignores_registry_test.dart` checks that every entry has the fields its kind
requires: a temporary entry names a JIRA issue (TINKERPOP-<n>) as its owner, an inherent one an official GLV's
precedent. A scenario whose traversal is a placeholder is reported as skipped with the placeholder's reason. The
feature tests print the registry size and every skipped scenario with its reason when they start and
when they finish.

### Keeping gremlin-dart current

Until gremlin-dart graduates from the Tinkubator, a failing `dart` job does not block a merge. Report the failure on
dev@tinkerpop.apache.org and in a JIRA issue with component gremlin-dart (or under TINKERPOP-3251).

1. until graduation, a master change that adds or changes a step, overload, predicate, token or scenario need not
   touch gremlin-dart;
2. the follow-up gremlin-dart PR, by whoever picks up the JIRA issue the failing `dart` job leads to, either
   implements it or adds a temporary `ignores.dart` or `exclusions.tsv` entry whose owner is the JIRA issue
   (TINKERPOP-<n>) whose work removes it; the registry and exclusion tests reject any other owner;
3. at graduation the duty to update the GLV moves to whoever changes the step, as for the other GLVs.

[tk]: https://tinkerpop.apache.org
[gremlin]: https://tinkerpop.apache.org/gremlin.html
[gs]: https://tinkerpop.apache.org/docs/current/reference/#gremlin-server
