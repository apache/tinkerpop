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

// Prints the line coverage of an lcov file:
//
//   dart run tool/coverage_summary.dart .dart_tool/coverage/lcov.info
//
// A line is counted once per source file, covered when any record of that
// file hit it, so a file or line listed more than once is not counted twice.
// There is no threshold: the command fails only when the file cannot be read.

import 'dart:io';

void main(List<String> args) {
  if (args.length != 1) {
    stderr.writeln('usage: dart run tool/coverage_summary.dart <lcov.info>');
    exit(2);
  }
  final file = File(args.single);
  if (!file.existsSync()) {
    stderr.writeln('${file.path} does not exist');
    exit(1);
  }

  // Source file -> line number -> covered.
  final lines = <String, Map<int, bool>>{};
  Map<int, bool>? current;
  for (final line in file.readAsLinesSync()) {
    if (line.startsWith('SF:')) {
      current = lines.putIfAbsent(line.substring(3), () => {});
    } else if (line.startsWith('DA:') && current != null) {
      final parts = line.substring(3).split(',');
      final number = int.parse(parts[0]);
      final hit = int.parse(parts[1]) > 0;
      current[number] = (current[number] ?? false) || hit;
    } else if (line == 'end_of_record') {
      current = null;
    }
  }

  final found = lines.values.fold(0, (n, l) => n + l.length);
  final hit = lines.values.fold(
    0,
    (n, l) => n + l.values.where((covered) => covered).length,
  );
  final percent = found == 0 ? 0.0 : hit * 100 / found;
  stdout.writeln(
    'Line coverage of lib/: ${percent.toStringAsFixed(1)}% '
    '($hit of $found lines in ${lines.length} files)',
  );
}
