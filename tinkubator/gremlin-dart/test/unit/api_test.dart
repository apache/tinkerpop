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

// The public surface: lib/gremlin_dart.dart is the only public library, every
// export in it names what it exports, and those names are the ones in
// api_names.txt.

const _barrel = 'lib/gremlin_dart.dart';
const _namesFile = 'test/unit/api_names.txt';
const _surfaceFixture = 'test/fixtures/api_surface.dart';
const _removedFixture = 'test/fixtures/removed_api_internal_names.dart';

/// Each export directive of [source], with comments removed and whitespace
/// collapsed.
List<String> exportDirectives(String source) {
  final code = source.replaceAll(RegExp(r'//[^\n]*'), '');
  return [
    for (final m in RegExp(r'\bexport\s[^;]*;').allMatches(code))
      m.group(0)!.replaceAll(RegExp(r'\s+'), ' '),
  ];
}

/// The names in the show clause of [directive], or null when it has none.
List<String>? showNames(String directive) {
  final m = RegExp(r'\bshow\s+([^;]*);$').firstMatch(directive);
  if (m == null) return null;
  return [
    for (final n in m.group(1)!.split(','))
      if (n.trim().isNotEmpty) n.trim(),
  ];
}

List<String> listedNames() => [
  for (final line in File(_namesFile).readAsLinesSync())
    if (line.isNotEmpty && !line.startsWith('#')) line,
];

Future<List<List<String>>> analyze(String fixture) async {
  final result = await Process.run(Platform.resolvedExecutable, [
    'analyze',
    '--format=machine',
    fixture,
  ]);
  return [
    for (final line in '${result.stdout}${result.stderr}'.split('\n'))
      if (RegExp(r'^(ERROR|WARNING|INFO)\|').hasMatch(line)) line.split('|'),
  ];
}

void main() {
  test('every export of the barrel has a show list and no hide', () {
    final directives = exportDirectives(File(_barrel).readAsStringSync());
    expect(directives, isNotEmpty);
    for (final d in directives) {
      expect(showNames(d), isNotNull, reason: 'no show clause: $d');
      expect(d, isNot(contains(' hide ')), reason: d);
    }
  });

  test('the barrel exports exactly the names in api_names.txt', () {
    final exported = [
      for (final d in exportDirectives(File(_barrel).readAsStringSync()))
        ...?showNames(d),
    ];
    final listed = listedNames();
    expect(listed, [...listed]..sort(), reason: '$_namesFile is not sorted');
    expect(listed.toSet(), hasLength(listed.length));
    expect([...exported]..sort(), listed);
  });

  test('api_surface.dart uses every listed name', () {
    final source = File(_surfaceFixture).readAsStringSync();
    final missing = [
      for (final name in listedNames())
        if (!RegExp('\\b${RegExp.escape(name)}\\b').hasMatch(source)) name,
    ];
    expect(missing, isEmpty);
  });

  test('api_surface.dart analyzes with no issues through the barrel', () async {
    final issues = await analyze(_surfaceFixture);
    expect(issues.map((i) => i.join('|')), isEmpty);
  }, timeout: const Timeout(Duration(minutes: 5)));

  test('each internal name is one analyzer error through the barrel', () async {
    final lines = File(_removedFixture).readAsLinesSync();
    final expected = <int>[
      for (var i = 0; i < lines.length; i++)
        if (lines[i].endsWith('// removed')) i + 1,
    ];
    expect(expected, hasLength(12));

    final issues = await analyze(_removedFixture);
    final errorLines = [
      for (final issue in issues)
        if (issue[0] == 'ERROR') int.parse(issue[4]),
    ]..sort();
    expect(errorLines, expected, reason: issues.join('\n'));
  }, timeout: const Timeout(Duration(minutes: 5)));
}
