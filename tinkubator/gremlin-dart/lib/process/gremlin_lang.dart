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

import 'dart:convert';
import 'dart:typed_data';

import 'package:uuid/uuid_value.dart';

import '../structure/graph.dart';
import 'traversal.dart';
import 'traversal_strategy.dart';

const int _int32Min = -2147483648;
const int _int32Max = 2147483647;

class GremlinLang {
  String _gremlin = '';
  final List<OptionsStrategy> _optionsStrategies;

  GremlinLang([GremlinLang? toClone])
    : _gremlin = toClone?._gremlin ?? '',
      _optionsStrategies = List.of(toClone?._optionsStrategies ?? []);

  List<OptionsStrategy> getOptionsStrategies() => _optionsStrategies;

  // -------------------------------------------------------------------------
  // Serialisation helpers
  // -------------------------------------------------------------------------

  String _predicateAsString(dynamic p) {
    // TextP is a P, so it is matched first.
    if (p is TextP) {
      final buf = StringBuffer('${p.operator}(');
      buf.write(_argAsString(p.value));
      if (p.hasOther) {
        buf.write(',${_argAsString(p.other)}');
      }
      buf.write(')');
      return buf.toString();
    }
    if (p is P) {
      final operatorName = p.operator.endsWith('_')
          ? p.operator.substring(0, p.operator.length - 1)
          : p.operator;
      if (operatorName == 'and' || operatorName == 'or') {
        return '${_predicateAsString(p.value)}.$operatorName(${_predicateAsString(p.other)})';
      }
      final buf = StringBuffer('$operatorName(');
      if (p.value is List && p.value is! Uint8List) {
        buf.write('[');
        buf.write((p.value as List).map(_argAsString).join(','));
        buf.write(']');
      } else {
        buf.write(_argAsString(p.value));
        if (p.hasOther) {
          buf.write(',${_argAsString(p.other)}');
        }
      }
      buf.write(')');
      return buf.toString();
    }
    throw ArgumentError('Expected P or TextP, got ${p.runtimeType}');
  }

  String _argAsString(dynamic arg) {
    if (arg == null) return 'null';
    if (arg is bool) return arg ? 'true' : 'false';

    if (arg is GLong) return '${arg.value}L';
    if (arg is GFloat) return _fpAsString(arg.value, 'F');
    if (arg is GDouble) return _fpAsString(arg.value, 'D');
    if (arg is GShort) return '${arg.value}S';
    if (arg is GByte) return '${arg.value}B';
    if (arg is GInt) return '${arg.value}';

    if (arg is int) {
      if (arg >= _int32Min && arg <= _int32Max) return '$arg';
      return '${arg}L';
    }
    if (arg is BigInt) return '${arg}N';
    if (arg is GDecimal) return _decimalAsString(arg);
    if (arg is GChar) return _charAsString(arg.codePoint);
    if (arg is Duration) return _durationAsString(arg);
    if (arg is double) {
      if (arg.isNaN) return 'NaN';
      if (arg.isInfinite) return arg > 0 ? '+Infinity' : '-Infinity';
      return _fpAsString(arg, 'D');
    }

    if (arg is DateTime) {
      return 'datetime("${arg.toUtc().toIso8601String()}")';
    }

    if (arg is UuidValue) {
      return 'UUID("${arg.toString()}")';
    }

    if (arg is String) {
      final escaped = arg
          .replaceAll(r'\', r'\\')
          .replaceAll("'", r"\'")
          .replaceAll('\n', r'\n')
          .replaceAll('\r', r'\r')
          .replaceAll('\t', r'\t');
      return "'$escaped'";
    }

    if (arg is P) return _predicateAsString(arg);

    if (arg is EnumValue) return arg.toString();

    if (arg is CardinalityValue) {
      return '${arg.cardinality}(${_argAsString(arg.value)})';
    }

    if (arg is TraversalStrategy && arg is! OptionsStrategy) {
      final name = arg.strategyName;
      final entries = arg.configuration.entries.toList();
      if (entries.isEmpty) return name;
      final cfg = entries
          .map((e) => '${e.key}:${_argAsString(e.value)}')
          .join(',');
      return 'new $name($cfg)';
    }

    if (arg is Vertex) return _argAsString(arg.id);

    if (arg is GremlinLang) return arg.getGremlin('__');

    if (arg is Traversal) {
      if (arg.graph != null) {
        throw StateError('Child traversal must be anonymous - use __ not g');
      }
      return arg.getGremlinLang().getGremlin('__');
    }

    if (arg is Uint8List) {
      return 'Binary("${base64.encode(arg)}")';
    }

    if (arg is Set) {
      if (arg.isEmpty) return '{}';
      return '{${arg.map(_argAsString).join(',')}}';
    }

    if (arg is Map) {
      if (arg.isEmpty) return '[:]';
      final parts = <String>[];
      arg.forEach((k, v) {
        final ks = _argAsString(k);
        final vs = _argAsString(v);
        parts.add(k is String ? '$ks:$vs' : '($ks):$vs');
      });
      return '[${parts.join(',')}]';
    }

    if (arg is List) {
      return '[${arg.map(_argAsString).join(',')}]';
    }

    throw ArgumentError('GremlinLang cannot represent type ${arg.runtimeType}');
  }

  // Java's BigDecimal.toString() without its exponent forms: the digits with
  // a '.' before the last scale digits, or the unscaled value and a positive
  // exponent for a negative scale. The server reads both back with the same
  // scale.
  static String _decimalAsString(GDecimal d) {
    if (d.scale < 0) return '${d.unscaled}E${-d.scale}M';
    final digits = d.unscaled.abs().toString().padLeft(d.scale + 1, '0');
    final sign = d.unscaled.isNegative ? '-' : '';
    if (d.scale == 0) return '$sign${digits}M';
    final point = digits.length - d.scale;
    return '$sign${digits.substring(0, point)}.${digits.substring(point)}M';
  }

  // A char literal holds one Java char, so a code point outside the BMP or a
  // lone surrogate cannot be written. Escapes follow Java's GremlinLang: the
  // usual backslash escapes, and \uXXXX outside printable ASCII.
  static String _charAsString(int codePoint) {
    if (codePoint < 0 ||
        codePoint > 0xFFFF ||
        (codePoint >= 0xD800 && codePoint <= 0xDFFF)) {
      throw ArgumentError.value(
        codePoint,
        'codePoint',
        'GChar must be a code point in 0x0000-0xFFFF outside the surrogates '
            '0xD800-0xDFFF',
      );
    }
    final String text;
    switch (codePoint) {
      case 0x5C:
        text = r'\\';
      case 0x27:
        text = r"\'";
      case 0x0A:
        text = r'\n';
      case 0x0D:
        text = r'\r';
      case 0x09:
        text = r'\t';
      default:
        text = codePoint < 0x20 || codePoint > 0x7E
            ? '\\u${codePoint.toRadixString(16).padLeft(4, '0')}'
            : String.fromCharCode(codePoint);
    }
    return "'$text'c";
  }

  // Duration(seconds,nanos), with false as a third argument for a negative
  // duration. Dart's Duration holds microseconds, so nanos is always a
  // multiple of 1000.
  static String _durationAsString(Duration d) {
    final total = d.inMicroseconds.abs();
    final seconds = total ~/ Duration.microsecondsPerSecond;
    final nanos = total % Duration.microsecondsPerSecond * 1000;
    return d.isNegative
        ? 'Duration($seconds,$nanos,false)'
        : 'Duration($seconds,$nanos)';
  }

  static String _fpAsString(double v, String suffix) {
    if (v.isNaN) return 'NaN';
    if (v.isInfinite) return v > 0 ? '+Infinity' : '-Infinity';
    if (v == v.truncateToDouble()) return '${v.toStringAsFixed(1)}$suffix';
    return '$v$suffix';
  }

  // -------------------------------------------------------------------------
  // Step / source builders
  // -------------------------------------------------------------------------

  // Each builder renders its arguments before it changes anything, so an
  // argument that cannot be rendered leaves this GremlinLang unchanged.

  GremlinLang addStep(String name, [List<dynamic>? args]) {
    final step = StringBuffer('.$name(');
    if (args != null) step.writeAll(args.map(_argAsString), ',');
    step.write(')');
    _gremlin += step.toString();
    return this;
  }

  GremlinLang addSource(String name, [List<dynamic>? args]) {
    if (name == 'withStrategies' && args != null) {
      final options = args.whereType<OptionsStrategy>().toList();
      final nonOptions = args.where((s) => s is! OptionsStrategy).toList();
      final argsStr = nonOptions.map(_argAsString).join(',');
      _optionsStrategies.addAll(options);
      if (nonOptions.isNotEmpty) {
        _gremlin += '.withStrategies($argsStr)';
      }
      return this;
    }
    // Strategy names for withoutStrategies are unquoted class-name identifiers,
    // not string literals.  Every other TinkerPop driver (Go, JS, Python)
    // renders them this way; the server parser requires bare identifiers.
    if (name == 'withoutStrategies' && args != null) {
      final names = args
          .map(strategyNameOf)
          .where((n) => n.isNotEmpty)
          .join(',');
      if (names.isNotEmpty) {
        _gremlin += '.withoutStrategies($names)';
      }
      return this;
    }
    final argsStr = args != null && args.isNotEmpty
        ? args.map(_argAsString).join(',')
        : '';
    _gremlin += '.$name($argsStr)';
    return this;
  }

  // -------------------------------------------------------------------------
  // Accessors
  // -------------------------------------------------------------------------

  String getGremlin([String prefix = 'g']) {
    if (_gremlin.isNotEmpty && !_gremlin.startsWith('.')) {
      return _gremlin;
    }
    return '$prefix$_gremlin';
  }

  /// Converts a single value to its gremlin-lang literal representation.
  static String valueToGremlinLiteral(dynamic value) =>
      GremlinLang()._argAsString(value);
}
