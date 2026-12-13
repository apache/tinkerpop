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

import 'dart:io';

import 'package:test/test.dart';

import '../feature/feature_runner.dart';
import '../feature/steps.dart' show skipTags;

/// The change sets that add the Dart API a placeholder stands in for. A
/// placeholder with any other owner, or none, must be skipped by a standard
/// tag.
const allowedPlaceholderOwners = <String>{'A4a', 'A6a'};

const _featureDir =
    '../../gremlin-test/src/main/resources/org/apache/tinkerpop/gremlin/test/features';

typedef Placeholder = ({String reason, String? owner});

/// Reads the generatedPlaceholders map that build/generate.groovy writes into
/// test/feature/gremlin.dart. The file is read as text so this test also runs
/// against a gremlin.dart generated before the map existed (no placeholders).
Map<String, Placeholder> readPlaceholders(String source) {
  final start = source.indexOf('generatedPlaceholders');
  if (start < 0) return <String, Placeholder>{};
  final literal = r"'((?:[^'\\]|\\.)*)'";
  final entry = RegExp(
    '$literal\\s*:\\s*\\(\\s*reason:\\s*$literal\\s*,\\s*'
    "owner:\\s*(null|$literal)\\s*,?\\s*\\)",
  );
  String unescape(String value) =>
      value.replaceAllMapped(RegExp(r'\\(.)'), (m) => m.group(1)!);
  return {
    for (final match in entry.allMatches(source.substring(start)))
      unescape(match.group(1)!): (
        reason: unescape(match.group(2)!),
        owner: match.group(3) == 'null' ? null : unescape(match.group(4)!),
      ),
  };
}

/// The problems with one placeholder; empty when a standard tag skips its
/// scenario or an allowed change set owns it.
List<String> placeholderProblems(
  String scenarioKey,
  Placeholder placeholder,
  Set<String>? tags,
) {
  if (tags == null) return ['name a scenario of the feature files'];
  if (tags.any(skipTags.containsKey)) return const [];
  if (allowedPlaceholderOwners.contains(placeholder.owner)) return const [];
  return [
    'be skipped by a standard tag or owned by one of '
        '$allowedPlaceholderOwners, not ${placeholder.owner}',
  ];
}

Directory _featureDirectory() {
  final configured = Platform.environment['CUCUMBER_FEATURE_FOLDER'];
  return Directory(configured ?? _featureDir);
}

/// The tags of every scenario, by the scenario key gremlin.dart uses.
Map<String, Set<String>> _scenarioTags(Directory root) {
  final runner = FeatureRunner();
  final rootPath = root.absolute.path;
  final tags = <String, Set<String>>{};
  for (final file in root.listSync(recursive: true).whereType<File>()) {
    if (!file.path.endsWith('.feature')) continue;
    final relative = file.absolute.path
        .substring(rootPath.length + 1)
        .replaceAll('\\', '/');
    for (final scenario in runner.parseFile(file).scenarios) {
      tags.putIfAbsent('$relative::${scenario.name}', () => <String>{});
      tags['$relative::${scenario.name}']!.addAll(scenario.tags);
    }
  }
  return tags;
}

void main() {
  group('translator placeholders', () {
    test('each is skipped by a standard tag or has an allowed owner', () {
      final placeholders = readPlaceholders(
        File('test/feature/gremlin.dart').readAsStringSync(),
      );
      final root = _featureDirectory();
      expect(root.existsSync(), isTrue, reason: 'no feature files at $root');
      final tags = _scenarioTags(root);
      final invalid = <String>[
        for (final entry in placeholders.entries)
          for (final problem in placeholderProblems(
            entry.key,
            entry.value,
            tags[entry.key],
          ))
            '${entry.key}: must $problem',
      ];
      expect(invalid, isEmpty);
    });

    test('reads the generated map and rejects an unowned placeholder', () {
      const source = '''
final Map<String, ({String reason, String? owner})> generatedPlaceholders =
    <String, ({String reason, String? owner})>{
  'a.feature::geo': (reason: 'geometry \\'x\\'', owner: null),
  'a.feature::match':
      (reason: 'no match', owner: 'A4a'),
  'a.feature::other': (reason: 'r', owner: 'R4'),
};
''';
      final placeholders = readPlaceholders(source);
      expect(placeholders.keys, [
        'a.feature::geo',
        'a.feature::match',
        'a.feature::other',
      ]);
      expect(placeholders['a.feature::geo']!.reason, "geometry 'x'");
      expect(
        placeholderProblems('g', placeholders['a.feature::geo']!, {
          'DataGeometry',
        }),
        isEmpty,
      );
      expect(
        placeholderProblems('g', placeholders['a.feature::geo']!, {}),
        isNotEmpty,
      );
      expect(
        placeholderProblems('m', placeholders['a.feature::match']!, {}),
        isEmpty,
      );
      expect(
        placeholderProblems('o', placeholders['a.feature::other']!, {}),
        isNotEmpty,
      );
      expect(
        placeholderProblems('o', placeholders['a.feature::other']!, null),
        isNotEmpty,
      );
    });
  });
}
