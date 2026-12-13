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

/// Copies the deprecation_consumer fixture to a temporary directory, points
/// its path dependency at this package, and returns the analyzer's machine
/// output for it.
Future<String> _analyzeConsumer(Directory dir) async {
  const fixture = 'test/fixtures/deprecation_consumer';
  final pubspec = File('$fixture/pubspec.yaml').readAsStringSync().replaceFirst(
    'path: ../../..',
    'path: ${Directory.current.path}',
  );
  File('${dir.path}/pubspec.yaml').writeAsStringSync(pubspec);
  Directory('${dir.path}/lib').createSync();
  File(
    '$fixture/lib/deprecation_consumer.dart',
  ).copySync('${dir.path}/lib/deprecation_consumer.dart');

  final get = await Process.run(Platform.resolvedExecutable, [
    'pub',
    'get',
    '--offline',
  ], workingDirectory: dir.path);
  expect(get.exitCode, 0, reason: '${get.stdout}${get.stderr}');

  final result = await Process.run(Platform.resolvedExecutable, [
    'analyze',
    '--format=machine',
    'lib',
  ], workingDirectory: dir.path);
  return '${result.stdout}${result.stderr}';
}

void main() {
  test('another package gets one deprecated_member_use info per deprecated '
      'use', () async {
    final dir = Directory.systemTemp.createTempSync('deprecation_consumer');
    try {
      final output = await _analyzeConsumer(dir);
      final lines = File(
        'test/fixtures/deprecation_consumer/lib/deprecation_consumer.dart',
      ).readAsLinesSync();
      final expected = <int>[
        for (var i = 0; i < lines.length; i++)
          if (lines[i].endsWith('// deprecated')) i + 1,
      ];
      expect(expected, hasLength(2));

      final diagnostics = [
        for (final line in output.split('\n'))
          if (line.contains('|')) line.split('|'),
      ];
      expect(
        [
          for (final d in diagnostics)
            if (d[2] == 'DEPRECATED_MEMBER_USE') int.parse(d[4]),
        ]..sort(),
        expected,
        reason: output,
      );
      expect(
        [
          for (final d in diagnostics)
            if (d[2] == 'DEPRECATED_MEMBER_USE') d[0],
        ],
        everyElement('INFO'),
        reason: output,
      );
      expect(diagnostics, hasLength(2), reason: output);
    } finally {
      dir.deleteSync(recursive: true);
    }
  }, timeout: const Timeout(Duration(minutes: 5)));
}
