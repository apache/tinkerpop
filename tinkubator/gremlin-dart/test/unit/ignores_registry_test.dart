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

import 'package:test/test.dart';

import '../feature/ignores.dart';

/// The owner a temporary entry must name: the JIRA issue (TINKERPOP-<n>)
/// whose work removes it, under "Keeping gremlin-dart current" in the README.
final jiraOwner = RegExp(r'^TINKERPOP-\d+$');

bool _present(String? value) => value != null && value.trim().isNotEmpty;

/// The problems with one entry; empty when it is valid.
List<String> entryProblems(FeatureIgnore entry) {
  final problems = <String>[];
  if (_present(entry.scenario) == _present(entry.tag)) {
    problems.add('names exactly one of scenario and tag');
  }
  if (!_present(entry.observed)) problems.add('records the observed failure');
  if (!_present(entry.reason)) problems.add('gives a reason');
  switch (entry.kind) {
    case IgnoreKind.temporary:
      if (!_present(entry.owner)) {
        problems.add('names an owner (temporary)');
      } else if (!jiraOwner.hasMatch(entry.owner!)) {
        problems.add('names a JIRA issue as its owner, not ${entry.owner}');
      }
    case IgnoreKind.inherent:
      if (!_present(entry.precedent)) {
        problems.add('names an official-GLV precedent (inherent)');
      }
      // An inherent entry stays, so no JIRA issue's work removes it.
      if (_present(entry.owner) && jiraOwner.hasMatch(entry.owner!)) {
        problems.add('names no JIRA issue as its owner, not ${entry.owner}');
      }
  }
  return problems;
}

void main() {
  group('feature ignore registry', () {
    test('every entry carries the fields its kind requires', () {
      final invalid = <String>[
        for (final entry in featureIgnores)
          for (final problem in entryProblems(entry))
            '${entry.key}: must $problem',
      ];
      expect(invalid, isEmpty);
    });

    test('no scenario or tag is listed twice', () {
      final keys = featureIgnores.map((entry) => entry.key).toList();
      expect(keys.toSet(), hasLength(keys.length));
    });

    test('rejects an entry without its required field or allowed owner', () {
      List<String> check(
        IgnoreKind kind, {
        String? scenario = 's',
        String? tag,
        String observed = 'x',
        String? owner,
        String? precedent,
      }) => entryProblems(
        FeatureIgnore(
          scenario: scenario,
          tag: tag,
          observed: observed,
          reason: 'y',
          kind: kind,
          owner: owner,
          precedent: precedent,
        ),
      );

      expect(check(IgnoreKind.temporary), isNotEmpty);
      expect(check(IgnoreKind.temporary, owner: 'gremlin-dart'), isNotEmpty);
      expect(check(IgnoreKind.temporary, owner: 'TINKERPOP'), isNotEmpty);
      expect(check(IgnoreKind.temporary, owner: 'TINKERPOP-'), isNotEmpty);
      expect(
        check(IgnoreKind.temporary, owner: 'TINKERPOP-9999', observed: ''),
        isNotEmpty,
      );
      expect(
        check(IgnoreKind.temporary, owner: 'TINKERPOP-9999', tag: 't'),
        isNotEmpty,
      );
      expect(check(IgnoreKind.temporary, owner: 'TINKERPOP-9999'), isEmpty);
      expect(
        check(
          IgnoreKind.temporary,
          scenario: null,
          tag: 't',
          owner: 'TINKERPOP-9999',
        ),
        isEmpty,
      );
      expect(check(IgnoreKind.inherent), isNotEmpty);
      expect(
        check(
          IgnoreKind.inherent,
          precedent: 'p.py:1',
          owner: 'TINKERPOP-9999',
        ),
        isNotEmpty,
      );
      expect(check(IgnoreKind.inherent, precedent: 'p.py:1'), isEmpty);
    });
  });
}
