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

final _dartBlock = RegExp(
  r'^```dart[ \t]*\r?\n(.*?)^```[ \t]*$',
  multiLine: true,
  dotAll: true,
);
final _importLine = RegExp(r'^import\s', multiLine: true);
final _mainFunction = RegExp(r'\bmain\s*\(');

// README examples print results and assign values only to show them, and the
// imports example lists imports nobody uses, so these lints do not apply.
const _ignores =
    '// ignore_for_file: avoid_print, unused_local_variable, unused_import\n';

/// The source of every ```dart block in [readme], in order.
List<String> readmeSnippets(String readme) => [
  for (final m in _dartBlock.allMatches(readme)) m.group(1)!,
];

/// The Dart file that is analyzed for [snippet]. A snippet with an import line
/// or a main function is kept as is; any other snippet is placed in an async
/// function, with `g` and `conn` declared for it.
String snippetFile(String snippet) {
  if (_importLine.hasMatch(snippet) || _mainFunction.hasMatch(snippet)) {
    return '$_ignores$snippet';
  }
  return '$_ignores'
      "import 'package:gremlin_dart/gremlin_dart.dart';\n"
      '\n'
      'late GraphTraversalSource g;\n'
      'late DriverRemoteConnection conn;\n'
      '\n'
      'Future<void> snippet() async {\n'
      '$snippet'
      '}\n';
}

void main() {
  test(
    'every dart block in README.md passes dart analyze --fatal-infos',
    () async {
      final snippets = readmeSnippets(File('README.md').readAsStringSync());
      expect(snippets, isNotEmpty);

      final dir = Directory('.dart_tool/readme_snippets');
      if (dir.existsSync()) dir.deleteSync(recursive: true);
      dir.createSync(recursive: true);
      final paths = <String>[];
      for (var i = 0; i < snippets.length; i++) {
        final path = '${dir.path}/snippet_${i + 1}.dart';
        File(path).writeAsStringSync(snippetFile(snippets[i]));
        paths.add(path);
      }

      final result = await Process.run(Platform.resolvedExecutable, [
        'analyze',
        '--fatal-infos',
        ...paths,
      ]);
      expect(
        result.exitCode,
        0,
        reason:
            'dart analyze reported issues in the README snippets '
            '(snippet_N.dart is the N-th dart block):\n'
            '${result.stdout}${result.stderr}',
      );
    },
    timeout: const Timeout(Duration(minutes: 5)),
  );
}
