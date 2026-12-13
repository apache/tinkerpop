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

`Cluster` spreads requests over several hosts with round-robin load balancing. It stops sending to a host after a
connection failure and starts again once the host responds:

```dart
final cluster = Cluster.build()
    .addContactPoints(['host1', 'host2'])
    .port(8182)
    .create();

final g = traversal().with_(cluster.connect());
final count = await g.V().count().next<int>();
await cluster.close();
```

`ClusterBuilder` also sets the path, TLS, the reconnect interval, the result batch size, the load balancing strategy,
authentication, retries and the `ConnectionOptions` used for every host.

## Common Imports

The library `package:gremlin_dart/gremlin_dart.dart` exports the traversal API (`traversal()`, `Anon`, `P`,
`TextP`, the tokens and the strategies), the structure types, and the driver classes. `SslOptions` and
`RetryOptions` are not exported from it yet, so import them from `driver/connection.dart`. Request interceptors are
[Dio](https://pub.dev/packages/dio) interceptors, so writing one needs the `dio` package:

```dart
import 'package:dio/dio.dart' show Interceptor;
import 'package:gremlin_dart/driver/connection.dart' show SslOptions, RetryOptions;
import 'package:gremlin_dart/gremlin_dart.dart';
```

## Configuration

`ConnectionOptions` configures `DriverRemoteConnection`, `Client` and, through `ClusterBuilder.options()`, `Cluster`:

| Option | Default | Description |
|---|---|---|
| `traversalSource` | `'g'` | The name of the traversal source on the server. |
| `headers` | `{}` | HTTP headers added to every request. |
| `auth` | `null` | `BasicAuth` or `SigV4Auth`, see [Request Interceptors and Authentication](#request-interceptors-and-authentication). |
| `interceptors` | `[]` | Dio interceptors that see every request. |
| `connectTimeout` | 30 seconds | Time allowed to open a connection. |
| `receiveTimeout` | 30 seconds | Time allowed to receive a response. |
| `idleTimeout` | 30 seconds | Time an unused connection stays open. |
| `maxConnectionsPerHost` | 8 | Size of the connection pool for each host. |
| `ssl` | `null` | `SslOptions`: trusted certificates, a client certificate and key, or skipping certificate verification. |
| `retryOptions` | `null` | `RetryOptions`: number of attempts, delay, exponential backoff and a retry condition. |
| `enableUserAgentOnConnect` | `true` | Sends the `x-gremlin-useragent` header. |
| `httpClientAdapter` | `null` | A Dio `HttpClientAdapter` that replaces the default transport. |

```dart
import 'package:gremlin_dart/driver/connection.dart' show SslOptions, RetryOptions;
import 'package:gremlin_dart/gremlin_dart.dart';

final conn = DriverRemoteConnection(
  'https://localhost:8182/gremlin',
  ConnectionOptions(
    traversalSource: 'g',
    auth: BasicAuth(username: 'stephen', password: 'password'),
    ssl: SslOptions(trustedCertificatesPath: 'ca.pem'),
    retryOptions: RetryOptions(maxAttempts: 5, useExponentialBackoff: true),
  ),
);
```

## Request Interceptors and Authentication

The `interceptors` option takes [Dio](https://pub.dev/packages/dio) interceptors. They run in list order before the
request is sent, and can read or change its headers and body:

```dart
import 'package:dio/dio.dart' show Interceptor, RequestInterceptorHandler, RequestOptions;
import 'package:gremlin_dart/gremlin_dart.dart' hide RequestOptions;

class TenantHeader extends Interceptor {
  @override
  void onRequest(RequestOptions options, RequestInterceptorHandler handler) {
    options.headers['x-tenant'] = 'example';
    handler.next(options);
  }
}

final conn = DriverRemoteConnection(
  'http://localhost:8182/gremlin',
  ConnectionOptions(interceptors: [TenantHeader()]),
);
```

`BasicAuth` sends an HTTP `Authorization: Basic` header built from a user name and password.

You may use `SigV4Auth` to sign requests with AWS Signature Version 4 for systems secured that way. Give it the
region and the service name that the system expects. Credentials come from a `StaticCredentialsProvider` or from
the standard AWS environment variables with `EnvironmentCredentialsProvider`:

```dart
final conn = DriverRemoteConnection(
  'https://host.example.com/gremlin',
  ConnectionOptions(
    auth: SigV4Auth(
      credentials: EnvironmentCredentialsProvider(),
      region: 'service-region-1',
      service: 'service-name',
    ),
  ),
);
```

Requests are signed after the interceptors in `interceptors` have run, so the signature covers their changes.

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

`tx.rollback()` discards the changes. `tx.close()` commits an open transaction unless `onClose()` sets another
`TransactionCloseBehavior`.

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
response carries one. An error status from the server is thrown as a `ResponseError`.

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

Gremlin-Dart does not support Domain Specific Languages yet.

## Differences

Gremlin-Dart follows canonical Gremlin closely, with a few changes forced by the Dart language:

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
  is added. A Dart `Duration` is sent as a Gremlin `Duration`; Dart keeps microseconds, so a duration cannot carry
  nanoseconds below that precision.

## Limitations

Gremlin-Dart has no release and is not published to pub.dev. It does not parse Gremlin strings, so a Gremlin string
can only be sent to the server with `Client`. It supports GraphBinary 4 over HTTP only, and it reads each response in
full before returning results (see [Streaming](#streaming)). `SslOptions` and `RetryOptions` are not exported from
`package:gremlin_dart/gremlin_dart.dart`.

## Application Examples

[example/basic.dart](example/basic.dart) connects to the server at `GREMLIN_SERVER_URL` (by default
`http://localhost:8182/gremlin`), reads people and their names, runs an anonymous traversal inside `repeat()`, and
reads results from a stream. Run it from `tinkubator/gremlin-dart` against a server that holds the modern graph:

```bash
GREMLIN_SERVER_URL=http://localhost:8182/gremlin dart run example/basic.dart
```

`mvn verify` runs it against the test server after the feature tests (see [Building and Testing](#building-and-testing)).

## Provider Defined Types

Gremlin-Dart does not support provider-defined types yet.

## Serialization

Gremlin-Dart reads and writes GraphBinary 4 only. Every request is sent with `Content-Type` and `Accept` set to
`application/vnd.graphbinary-v4.0`, and the serializer cannot be replaced. GraphSON is not supported.

### Streaming

`Client.stream()` returns a `Stream` of results, and a remote traversal reads its results from such a stream, which
`toStream()` hands to the caller (see [Differences](#differences)). The driver still reads the whole HTTP response
before it decodes the first result, so results arrive only after the server has finished the response:

```dart
final client = Client('http://localhost:8182/gremlin');
await for (final name in client.stream('g.V().values("name")')) {
  print(name);
}
await client.close();
```

## Building and Testing

Gremlin-Dart is not part of the main TinkerPop Maven build, so its Maven commands are run with `-f` from the root of
the repository. The module needs a local `4.0.0-SNAPSHOT` build of the TinkerPop modules it uses. Build them first
from the repository root:

```bash
mvn clean install -DskipTests -pl gremlin-server,gremlin-test,gremlin-language -am
```

This also builds the Gremlin Server test Docker image that `mvn verify` uses. The build fails early if the version in
`tinkubator/gremlin-dart/pom.xml` differs from the version of the root `pom.xml`.

The unit tests need only the Dart SDK:

```bash
cd tinkubator/gremlin-dart
dart pub get
dart test test/unit/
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
A permanent exclusion gives the evidence that no request can carry the overload; a temporary one names the change that
removes it. `test/unit/render_corpus_test.dart` renders each corpus row's Dart call, checks the rendering and the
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

This starts a test server on port 45940 with `docker compose` and, in a `dart:3.14` container, runs `dart analyze`,
the unit tests, the integration tests in `test/integration`, the feature tests and `example/basic.dart` (set
`DART_VERSION` to use another Dart image tag). Do not run it at the same time as another GLV's integration tests,
because they all use the same ports and the tests change the server's graphs.

To run the integration or feature tests against a server you started yourself, set `GREMLIN_SERVER_URL`:

```bash
GREMLIN_SERVER_URL=http://localhost:45940/gremlin dart test test/integration/
GREMLIN_SERVER_URL=http://localhost:45940/gremlin dart test test/feature/ --timeout=120s
```

The integration tests fail when `GREMLIN_SERVER_URL` is not set.

If `GREMLIN_SERVER_URL` is not set and no server is listening on `http://localhost:45940/gremlin`, the feature tests
are reported as skipped.

A scenario is also reported as skipped when it has one of the tags that every official GLV skips
(`@AllowNullPropertyValues`, `@MultiLabelDefault`, `@StepWrite`, `@DataGeometry`), or when the registry in
`test/feature/ignores.dart` lists it or one of its tags. Each registry entry records the failure the scenario showed
and why it is skipped, and `test/unit/ignores_registry_test.dart` checks that every entry has the fields its kind
requires. A scenario whose traversal is a placeholder is reported as skipped with the placeholder's reason. The
feature tests print the registry size and every skipped scenario with its reason when they start and
when they finish.

[tk]: https://tinkerpop.apache.org
[gremlin]: https://tinkerpop.apache.org/gremlin.html
[gs]: https://tinkerpop.apache.org/docs/current/reference/#gremlin-server
