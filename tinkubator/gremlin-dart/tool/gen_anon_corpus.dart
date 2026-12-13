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

/// Writes the `__` rows of the render corpus from its GraphTraversal rows.
///
/// Each `__` overload of java-overloads.tsv that has no row in exclusions.tsv
/// gets the sample arguments of the GraphTraversal overload with the same
/// erased signature: the gremlin `g.V().step(args)` becomes
/// `g.inject(1).map(__.step(args))` and the Dart call
/// `g.V().step(args)` in render_corpus_test.dart becomes
/// `g.inject(1).map_(Anon.step(args))`. The rows replace the `__` rows of
/// render-corpus.tsv and the calls go to test/unit/anon_corpus_cases.dart.
/// render_corpus_test.dart fails when either file differs from a fresh run.
///
/// Run from tinkubator/gremlin-dart: dart run tool/gen_anon_corpus.dart
void main() {
  for (final MapEntry(key: path, value: content)
      in generateAnonCorpus().entries) {
    File(path).writeAsStringSync(content);
    stdout.writeln('wrote $path');
  }
}

const corpusFile = 'src/test/resources/render-corpus.tsv';
const casesFile = 'test/unit/anon_corpus_cases.dart';
const _exclusionsFile = 'src/test/resources/exclusions.tsv';
const _overloadsFile = 'src/test/resources/java-overloads.tsv';
const _testFile = 'test/unit/render_corpus_test.dart';

/// The steps whose Anon static takes fewer positional arguments than the
/// GraphTraversal method (today's counts, as DartTranslateVisitor's
/// ANONYMOUS_COUNTS): their `__` rows take the sample of the overload's List
/// row (case id ending in `-list`), which fits the Anon count.
const _anonListForm = {'cap', 'elementMap', 'propertyMap', 'valueMap'};

/// The type variables of the GraphTraversal and `__` declarations; they erase
/// to Object.
const _typeVariables = {'A', 'B', 'E', 'E2', 'M', 'S', 'S2', 'U', 'V'};

/// The generated content of render-corpus.tsv and anon_corpus_cases.dart, by
/// path relative to the package root.
Map<String, String> generateAnonCorpus() {
  final excluded = {
    for (final cols in _rows(_exclusionsFile))
      if (cols[0] == '__') cols[1],
  };
  final anonOverloads = [
    for (final cols in _rows(_overloadsFile))
      if (cols[0] == '__' && !excluded.contains(cols[1])) cols[1],
  ]..sort();

  final traversalRows = <String, List<String>>{};
  final listRows = <String, List<String>>{};
  for (final cols in _rows(corpusFile)) {
    if (cols[0] != 'GraphTraversal') continue;
    if (cols[2].endsWith('-list')) listRows[erase(cols[1])] ??= cols;
    // The first row of an overload gives the `__` sample; later rows of the
    // same overload (its null and List forms) have no `__` row.
    final key = erase(cols[1]);
    final previous = traversalRows[key];
    if (previous == null) {
      traversalRows[key] = cols;
    } else if (previous[1] != cols[1]) {
      throw StateError('two GraphTraversal overloads erase to $key');
    }
  }
  final calls = _traversalCalls(File(_testFile).readAsStringSync());

  final rows = <String>[];
  final cases = <String>[];
  for (final overload in anonOverloads) {
    final step = overload.substring(0, overload.indexOf('('));
    final source = _anonListForm.contains(step)
        ? listRows[erase(overload)]
        : traversalRows[erase(overload)];
    if (source == null) {
      throw StateError(
        '__ $overload has no GraphTraversal corpus row'
        '${_anonListForm.contains(step) ? ' in the List form' : ''}; '
        'give it one or an exclusion',
      );
    }
    final caseId = 'anon-${source[2].substring('traversal-'.length)}';
    final call = calls[source[2]];
    if (call == null) throw StateError('no Dart call for ${source[2]}');
    rows.add(
      [
        '__',
        overload,
        caseId,
        _wrap(source[3], 'g.V().$step(', 'g.inject(1).map(__.', ')'),
        _wrap(source[4], 'g.V().$step(', 'g.inject(1).map(__.', ')'),
        ...source.skip(5),
      ].join('\t'),
    );
    cases.add(
      "  '$caseId': (g) => "
      '${_wrap(call, 'g.V().', 'g.inject(1).map_(Anon.', ')')},',
    );
  }

  final corpus = [
    for (final line in File(corpusFile).readAsLinesSync())
      if (!line.startsWith('__\t')) line,
    ...rows,
  ];
  return {
    corpusFile: '${corpus.join('\n')}\n',
    casesFile: '$_casesHeader${cases.join('\n')}\n};\n',
  };
}

/// [overload] with its type arguments removed and its type variables replaced
/// by Object, so that `all(P<S2>)` and `all(P<A>)` match.
String erase(String overload) {
  var erased = overload;
  for (var prev = ''; prev != erased;) {
    prev = erased;
    erased = erased.replaceAll(RegExp(r'<[^<>]*>'), '');
  }
  final open = erased.indexOf('(');
  final params = erased.substring(open + 1, erased.length - 1);
  final types = [
    for (final param in params.isEmpty ? <String>[] : params.split(','))
      param.trim().replaceFirstMapped(
        RegExp(r'^(\w+)((?:\.\.\.)?)$'),
        (m) => '${_typeVariables.contains(m[1]) ? 'Object' : m[1]}${m[2]}',
      ),
  ];
  return '${erased.substring(0, open)}(${types.join(', ')})';
}

/// [text] with [prefix] replaced by [start] and [end] appended.
String _wrap(String text, String prefix, String start, String end) {
  if (!text.startsWith(prefix)) {
    throw StateError('$text does not start with $prefix');
  }
  return '$start${text.substring('g.V().'.length)}$end';
}

List<List<String>> _rows(String file) => [
  for (final line in File(file).readAsLinesSync())
    if (line.isNotEmpty && !line.startsWith('#')) line.split('\t'),
];

/// The body of each `'traversal-…': (g) => body,` entry of [source], on one
/// line.
Map<String, String> _traversalCalls(String source) {
  final calls = <String, String>{};
  final entry = RegExp(r"^  '(traversal-[^']+)': \(g\) =>", multiLine: true);
  for (final match in entry.allMatches(source)) {
    calls[match[1]!] = _oneLine(_expression(source, match.end));
  }
  return calls;
}

/// The expression of [source] from [start] up to the next comma outside
/// brackets and string literals.
String _expression(String source, int start) {
  var depth = 0;
  for (var i = start; i < source.length; i++) {
    final c = source[i];
    if (c == "'" || c == '"') {
      i++;
      while (source[i] != c) {
        if (source[i] == r'\') i++;
        i++;
      }
    } else if ('([{'.contains(c)) {
      depth++;
    } else if (')]}'.contains(c)) {
      depth--;
    } else if (c == ',' && depth == 0) {
      return source.substring(start, i).trim();
    }
  }
  throw StateError('unterminated entry at $start');
}

/// [expression] with the line breaks and trailing commas of a formatted
/// multi-line call removed.
String _oneLine(String expression) => expression
    .replaceAll(RegExp(r',\s*\n\s*([)\]}])'), r'$1')
    .replaceAll(RegExp(r'([(\[{])\s*\n\s*'), r'$1')
    .replaceAll(RegExp(r'\s*\n\s*([)\]}])'), r'$1')
    .replaceAll(RegExp(r'\s*\n\s*'), ' ');

const _casesHeader = '''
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

// Generated by tool/gen_anon_corpus.dart from the GraphTraversal rows of
// render-corpus.tsv and their calls in render_corpus_test.dart. Do not edit;
// change those and run: dart run tool/gen_anon_corpus.dart

import 'package:gremlin_dart/gremlin_dart.dart';

// dart format off
/// The Dart call of each `__` corpus case id.
final Map<String, Traversal Function(GraphTraversalSource g)> anonCorpusCases = {
''';
