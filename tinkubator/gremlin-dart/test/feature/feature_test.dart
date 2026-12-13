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

import 'cucumber_world.dart';
import 'feature_runner.dart';
import 'graph_setup.dart';
import 'ignores.dart';
import 'steps.dart';

const defaultFeatureDir =
    '../../gremlin-test/src/main/resources/org/apache/tinkerpop/gremlin/test/features';
const defaultServerUrl = 'http://localhost:45940/gremlin';

/// Part of the UnsupportedError message of every translator placeholder in
/// gremlin.dart.
const placeholderMarker = ': not translatable to Dart: ';

// Scenarios mutate the server's shared graphs, so never run two suites against
// the same server at the same time: they corrupt each other's data and produce
// spurious failures (counts that are 0 instead of 1).
void main() {
  final featureDir =
      Platform.environment['CUCUMBER_FEATURE_FOLDER'] ?? defaultFeatureDir;
  final featureDirectory = _featureDirectory(featureDir);
  final serverUrl =
      Platform.environment['GREMLIN_SERVER_URL'] ?? defaultServerUrl;
  final featureFiles = _discoverFeatureFiles(featureDirectory);
  final runner = FeatureRunner();

  late Map<String, DataGraph> graphDataMap;
  Object? setupError;

  setUpAll(() async {
    try {
      await GraphSetup(serverUrl).submit('g.inject(1)', 'ggraph');
      final graphSetup = GraphSetup(serverUrl);
      await graphSetup.resetAllDataGraphs();
      graphDataMap = await graphSetup.loadAllDataGraphs();
    } catch (error) {
      // An explicitly configured server that fails setup is a real failure, not
      // something to skip: a skipped suite reports success with zero tests run.
      if (Platform.environment.containsKey('GREMLIN_SERVER_URL')) rethrow;
      setupError = error;
      stdout.writeln(
        'Skipping gremlin-dart feature tests: Gremlin Server at '
        '$serverUrl is unreachable or not ready ($error)',
      );
    }
  });

  final skipped = <String>[];
  tearDownAll(() {
    _printSkipReport(skipped);
    stdout.writeln(
      'Feature run with PARAMETERIZE=$parameterize: '
      '$parameterizedRequestCount requests with parameters',
    );
  });

  group('Gremlin language feature tests', () {
    for (final file in featureFiles) {
      final feature = runner.parseFile(file);
      for (final scenario in feature.scenarios) {
        final scenarioKey = _scenarioKey(file, featureDirectory, scenario.name);
        final skipReason =
            scenarioSkipReason(scenario) ?? placeholderSkipReason(scenarioKey);
        if (skipReason != null) {
          skipped.add(
            '${_relativePath(file.path)}: ${scenario.name}: $skipReason',
          );
        }
        test(
          '${_relativePath(file.path)}: ${scenario.name}',
          () async {
            if (setupError != null) {
              markTestSkipped('Gremlin Server at $serverUrl is unreachable.');
              return;
            }
            final world = CucumberWorld(serverUrl, graphDataMap);
            try {
              await FeatureSteps(world).run(scenario, scenarioKey);
            } on UnsupportedError catch (error) {
              // A translator placeholder (build/generate.groovy) that
              // generatedPlaceholders does not list; placeholderSkipReason
              // skips every listed one before it runs.
              final message = error.message ?? '';
              if (!message.contains(placeholderMarker)) rethrow;
              skipped.add(
                '${_relativePath(file.path)}: ${scenario.name}: '
                'placeholder: $message',
              );
              markTestSkipped(message);
            }
          },
          // Reported by the test runner as skipped, not passed, so a green
          // suite cannot hide an untested scenario.
          skip: skipReason ?? false,
        );
      }
    }
    _printSkipReport(skipped);

    if (featureFiles.isEmpty) {
      test('feature discovery', () {
        if (setupError != null) {
          markTestSkipped('Gremlin Server at $serverUrl is unreachable.');
          return;
        }
        fail('No .feature files found under $featureDir');
      });
    }
  });
}

/// Prints the registry size by kind and every scenario the suite skips, with
/// its reason. It runs when the suite starts and again when it ends, so the
/// numbers are next to both the first and the last result in the log.
void _printSkipReport(List<String> skipped) {
  final byKind = {
    for (final kind in IgnoreKind.values)
      kind.name: featureIgnores.where((entry) => entry.kind == kind).length,
  };
  final sizes = byKind.entries.map((e) => '${e.value} ${e.key}').join(', ');
  stdout.writeln(
    'Feature ignore registry: ${featureIgnores.length} entries ($sizes); '
    '${skipped.length} scenarios skipped:',
  );
  for (final line in skipped) {
    stdout.writeln('  skipped $line');
  }
}

List<File> _discoverFeatureFiles(Directory featureDirectory) {
  if (!featureDirectory.existsSync()) return <File>[];
  final files = featureDirectory
      .listSync(recursive: true)
      .whereType<File>()
      .where((file) => file.path.endsWith('.feature'))
      .toList();
  files.sort((a, b) => a.path.compareTo(b.path));
  return files;
}

String _scenarioKey(File featureFile, Directory featureDirectory, String name) {
  final root = featureDirectory.absolute.path;
  final path = featureFile.absolute.path;
  if (!path.startsWith('$root${Platform.pathSeparator}')) {
    throw StateError('Feature $path is outside $root');
  }
  final relative = path.substring(root.length + 1).replaceAll('\\', '/');
  return '$relative::$name';
}

Directory _featureDirectory(String featureDir) {
  final dir = Directory(featureDir);
  if (dir.existsSync() || featureDir.startsWith('/')) return dir;

  final monorepoRelative = Directory('../$featureDir');
  if (monorepoRelative.existsSync()) return monorepoRelative;

  final packageRelative = Directory(featureDir.replaceFirst('../../', '../'));
  if (packageRelative.existsSync()) return packageRelative;

  return dir;
}

String _relativePath(String path) {
  final cwd = Directory.current.absolute.path;
  final absolute = File(path).absolute.path;
  if (absolute.startsWith(cwd)) {
    return absolute.substring(cwd.length + 1);
  }
  return path;
}
