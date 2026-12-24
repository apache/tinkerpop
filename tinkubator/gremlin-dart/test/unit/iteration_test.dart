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

import 'package:gremlin_dart/src/process/graph_traversal.dart';
import 'package:gremlin_dart/src/process/gremlin_lang.dart';
import 'package:gremlin_dart/src/process/traversal.dart';
import 'package:gremlin_dart/src/process/traversal_strategy.dart';
import 'package:test/test.dart';

/// Stands in for the remote strategy: each submission is counted, its gremlin
/// recorded, and the results come from [source].
class _FakeStrategies extends TraversalStrategies {
  final Stream<dynamic> Function() source;
  final submitted = <String>[];

  _FakeStrategies(this.source);

  int get submissions => submitted.length;

  @override
  Future<void> applyStrategies(Traversal traversal) async {
    submitted.add(traversal.getGremlinLang().getGremlin());
    traversal.resultsStream = source();
  }
}

class _Boom implements Exception {}

/// A traversal whose results are [items], in order.
(GraphTraversal, _FakeStrategies) _traversal(List<dynamic> items) =>
    _fromStream(() => Stream<dynamic>.fromIterable(items));

(GraphTraversal, _FakeStrategies) _fromStream(
  Stream<dynamic> Function() source,
) {
  final strategies = _FakeStrategies(source);
  return (GraphTraversal(null, strategies, GremlinLang()).V(), strategies);
}

/// 'a', then an error.
Stream<dynamic> _failing(_Boom error) async* {
  yield 'a';
  throw error;
}

void main() {
  group('pulling', () {
    test('next twice returns the first two results', () async {
      final (t, s) = _traversal(['a', 'b', 'c']);
      expect(await t.next<String>(), 'a');
      expect(await t.next<String>(), 'b');
      expect(s.submissions, 1);
    });

    test('next then toList returns the rest', () async {
      final (t, s) = _traversal(['a', 'b', 'c']);
      expect(await t.next<String>(), 'a');
      expect(await t.toList<String>(), ['b', 'c']);
      expect(await t.toList<String>(), isEmpty);
      expect(s.submissions, 1);
    });

    test('nextN reads across a bulked traverser', () async {
      final (t, _) = _traversal(['a', Traverser('b', 3), 'c']);
      expect(await t.nextN<String>(2), ['a', 'b']);
      expect(await t.nextN<String>(3), ['b', 'b', 'c']);
    });

    test('nextN past the end returns what is left, then empty', () async {
      final (t, _) = _traversal(['a', 'b']);
      expect(await t.nextN<String>(5), ['a', 'b']);
      expect(await t.nextN<String>(5), isEmpty);
    });

    test('nextN(0) returns an empty list and consumes nothing', () async {
      final (t, s) = _traversal(['a']);
      expect(await t.nextN<String>(0), isEmpty);
      expect(s.submissions, 1);
      expect(await t.next<String>(), 'a');
    });

    test('nextN(-1) throws ArgumentError and submits nothing', () async {
      final (t, s) = _traversal(['a']);
      await expectLater(t.nextN<String>(-1), throwsArgumentError);
      expect(s.submissions, 0);
      expect(await t.next<String>(), 'a');
    });

    test('hasNext submits once and does not consume', () async {
      final (t, s) = _traversal(['a']);
      expect(await t.hasNext(), isTrue);
      expect(await t.hasNext(), isTrue);
      expect(await t.next<String>(), 'a');
      expect(await t.hasNext(), isFalse);
      expect(s.submissions, 1);
    });

    test('next() with no result left throws StateError', () async {
      final (t, _) = _traversal(['a']);
      expect(await t.next<String>(), 'a');
      await expectLater(t.next<String>(), throwsStateError);
      final (empty, _) = _traversal([]);
      await expectLater(empty.next<dynamic>(), throwsStateError);
    });

    test('a bulked traverser gives bulk results', () async {
      final (t, _) = _traversal([Traverser('x', 3), Traverser('y', 0)]);
      expect(await t.toList<String>(), ['x', 'x', 'x']);
    });

    test('toSet returns the distinct rest', () async {
      final (t, _) = _traversal(['a', Traverser('b', 2), 'c', 'a']);
      expect(await t.next<String>(), 'a');
      expect(await t.toSet<String>(), {'b', 'c', 'a'});
      expect(await t.toSet<String>(), isEmpty);
    });

    test('toStream after next throws StateError', () async {
      final (t, _) = _traversal(['a', 'b']);
      await t.next<String>();
      expect(() => t.toStream<String>(), throwsStateError);
      expect(await t.next<String>(), 'b');
    });

    test('no step can be added after a terminal call', () async {
      final (t, _) = _traversal(['a']);
      await t.hasNext();
      expect(() => t.out(), throwsStateError);
    });
  });

  group('iterate', () {
    test('from fresh submits a copy with discard()', () async {
      final (t, s) = _traversal(['a']);
      final before = t.getGremlinLang().getGremlin();
      await t.iterate();
      expect(t.getGremlinLang().getGremlin(), before);
      expect(s.submitted, ['$before.discard()']);
      expect(await t.toList<dynamic>(), isEmpty);
    });

    test('after next drains the rest without a new request', () async {
      final (t, s) = _traversal(['a', 'b', 'c']);
      await t.next<String>();
      await t.iterate();
      expect(s.submitted, ['g.V()']);
      expect(await t.hasNext(), isFalse);
    });
  });

  group('typed results', () {
    test('toList throws the TypeError and the rest stays available', () async {
      final (t, _) = _traversal(['a', 1, 'b']);
      await expectLater(t.toList<String>(), throwsA(isA<TypeError>()));
      expect(await t.toList<String>(), ['b']);
    });

    test('next consumes a value that is not an R', () async {
      final (t, _) = _traversal([1, 'b']);
      await expectLater(t.next<String>(), throwsA(isA<TypeError>()));
      expect(await t.next<String>(), 'b');
    });

    test('nextN and toSet throw the TypeError and keep pulling', () async {
      final (t, _) = _traversal(['a', 1, 'b', 2, 'c']);
      await expectLater(t.nextN<String>(5), throwsA(isA<TypeError>()));
      await expectLater(t.toSet<String>(), throwsA(isA<TypeError>()));
      expect(await t.nextN<String>(5), ['c']);
    });
  });

  group('claimed by toStream', () {
    Future<void> expectClaimed(GraphTraversal t) async {
      final claimed = throwsA(
        isA<StateError>().having(
          (e) => e.message,
          'message',
          'results already claimed by toStream()',
        ),
      );
      await expectLater(t.hasNext(), claimed);
      await expectLater(t.next<dynamic>(), claimed);
      await expectLater(t.nextN<dynamic>(1), claimed);
      await expectLater(t.toList<dynamic>(), claimed);
      await expectLater(t.toSet<dynamic>(), claimed);
      await expectLater(t.iterate(), claimed);
      expect(() => t.toStream<dynamic>(), claimed);
    }

    test('every terminal call throws before listen', () async {
      final (t, s) = _traversal(['a']);
      t.toStream<String>();
      await expectClaimed(t);
      expect(s.submissions, 0);
    });

    test('every terminal call throws after listen', () async {
      final (t, s) = _traversal(['a']);
      expect(await t.toStream<String>().toList(), ['a']);
      await expectClaimed(t);
      expect(s.submissions, 1);
    });
  });

  group('failed', () {
    test('an error is rethrown identically by every later call', () async {
      final error = _Boom();
      final (t, s) = _fromStream(() => _failing(error));
      expect(await t.next<String>(), 'a');
      Object? first;
      StackTrace? firstTrace;
      try {
        await t.next<String>();
      } catch (e, st) {
        first = e;
        firstTrace = st;
      }
      expect(first, same(error));
      for (final call in <Future<dynamic> Function()>[
        t.hasNext,
        t.next<dynamic>,
        () => t.nextN<dynamic>(1),
        t.toList<dynamic>,
        t.toSet<dynamic>,
        t.iterate,
      ]) {
        try {
          await call();
          fail('expected the error');
        } catch (e, st) {
          expect(e, same(error));
          expect(st.toString(), firstTrace.toString());
        }
      }
      expect(() => t.toStream<dynamic>(), throwsA(same(error)));
      expect(s.submissions, 1);
    });

    test('a failure to submit is rethrown by later calls', () async {
      final error = _Boom();
      final (t, _) = _fromStream(() => throw error);
      await expectLater(t.toList<dynamic>(), throwsA(same(error)));
      await expectLater(t.hasNext(), throwsA(same(error)));
    });
  });

  group('toStream', () {
    test('emits typed values', () async {
      final (t, _) = _traversal(['a', 'b']);
      final stream = t.toStream<String>();
      expect(stream, isA<Stream<String>>());
      expect(await stream.toList(), ['a', 'b']);
    });

    test('a value that is not an R is a TypeError event', () async {
      final (t, _) = _traversal(['a', 1]);
      await expectLater(
        t.toStream<String>(),
        emitsInOrder(['a', emitsError(isA<TypeError>()), emitsDone]),
      );
    });

    test('a traverser with bulk 3 gives 3 events', () async {
      final (t, _) = _traversal([Traverser('x', 3)]);
      expect(await t.toStream<String>().toList(), ['x', 'x', 'x']);
    });

    test('nothing is sent before listen', () async {
      final (t, s) = _traversal(['a']);
      final stream = t.toStream<String>();
      await Future<void>.delayed(Duration.zero);
      expect(s.submissions, 0);
      await stream.toList();
      expect(s.submissions, 1);
    });

    test('a second listen throws StateError', () async {
      final (t, _) = _traversal(['a']);
      final stream = t.toStream<String>();
      stream.listen(null);
      expect(() => stream.listen(null), throwsStateError);
    });

    test('cancel runs the generator finally and stops events', () async {
      final log = <String>[];
      Stream<dynamic> source() async* {
        try {
          for (var i = 0; i < 5; i++) {
            log.add('yield $i');
            yield i;
          }
        } finally {
          log.add('finally');
        }
      }

      final (t, _) = _fromStream(source);
      final received = <int>[];
      final first = Completer<void>();
      late StreamSubscription<int> sub;
      sub = t.toStream<int>().listen((v) {
        received.add(v);
        if (!first.isCompleted) first.complete();
      });
      await first.future;
      await sub.cancel();
      await Future<void>.delayed(Duration.zero);
      expect(log, contains('finally'));
      expect(received, [0]);
      expect(() => t.toStream<int>(), throwsStateError);
    });

    test(
      'an error event is followed by done and fails the traversal',
      () async {
        final error = _Boom();
        final (t, _) = _fromStream(() => _failing(error));
        await expectLater(
          t.toStream<String>(),
          emitsInOrder(['a', emitsError(same(error)), emitsDone]),
        );
        await expectLater(t.toList<dynamic>(), throwsA(same(error)));
        expect(() => t.toStream<dynamic>(), throwsA(same(error)));
      },
    );

    test('pause holds the generator until resume', () async {
      final log = <String>[];
      Stream<dynamic> source() async* {
        for (var i = 0; i < 3; i++) {
          log.add('yield $i');
          yield i;
        }
      }

      final (t, _) = _fromStream(source);
      final received = <int>[];
      final done = Completer<void>();
      final sub = t.toStream<int>().listen(received.add, onDone: done.complete);
      sub.pause();
      for (var i = 0; i < 5; i++) {
        await Future<void>.delayed(Duration.zero);
      }
      expect(received, isEmpty);
      expect(log.length, lessThanOrEqualTo(1));
      sub.resume();
      await done.future;
      expect(received, [0, 1, 2]);
      expect(log, ['yield 0', 'yield 1', 'yield 2']);
      await sub.cancel();
    });

    test('toStream with no type argument is a Stream<dynamic>', () async {
      final (t, _) = _traversal(['a', 1]);
      expect(await t.toStream().toList(), ['a', 1]);
    });
  });
}
