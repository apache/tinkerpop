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

import '../structure/graph.dart';
import 'gremlin_lang.dart';
import 'traversal_strategy.dart';

const Object _predicateUnspecified = Object();

class Traversal {
  final Graph? graph;
  final TraversalStrategies? traversalStrategies;
  final GremlinLang gremlinLang;

  // Non-private so subclasses and strategies in other files can set them.
  Stream<dynamic>? resultsStream;
  Future<void>? _strategiesApplied;

  Traversal(this.graph, this.traversalStrategies, [GremlinLang? gremlinLang])
    : gremlinLang = gremlinLang ?? GremlinLang();

  GremlinLang getGremlinLang() => gremlinLang;

  /// Whether the traversal has been submitted. No step can be added to a
  /// submitted traversal.
  bool get isLocked => _strategiesApplied != null;

  Future<void> applyStrategies() {
    _strategiesApplied ??=
        traversalStrategies?.applyStrategies(this) ?? Future.value();
    return _strategiesApplied!;
  }

  Future<List<T>> toList<T>() async {
    await applyStrategies();
    final result = <T>[];
    await for (final item in resultsStream ?? const Stream.empty()) {
      if (item is Traverser) {
        for (int i = 0; i < item.bulk; i++) {
          result.add(item.object as T);
        }
      } else {
        result.add(item as T);
      }
    }
    return result;
  }

  Future<T?> next<T>() async {
    await applyStrategies();
    if (resultsStream == null) return null;
    // For one-off next(), collect into list then take first; streaming
    // callers should use toList() or iterate() for efficiency.
    final items = await toList<T>();
    return items.isEmpty ? null : items.first;
  }

  Future<void> iterate() async {
    if (!isLocked) gremlinLang.addStep('discard');
    await applyStrategies();
    await resultsStream?.drain<void>();
  }

  @override
  String toString() => gremlinLang.getGremlin();
}

class RemoteTraversal extends Traversal {
  RemoteTraversal(Stream<dynamic> stream) : super(null, null) {
    resultsStream = stream;
  }
}

class Traverser<T> {
  final T object;
  int bulk;

  Traverser(this.object, [int? bulk]) : bulk = bulk ?? 1;
}

// ---------------------------------------------------------------------------
// Predicate
// ---------------------------------------------------------------------------

class P {
  final String operator;
  final dynamic value;
  final dynamic _other;

  /// A predicate [operator] applied to [value]. [other] is the second operand
  /// of a two-operand predicate (`between`, `inside`, `outside`, `and`, `or`);
  /// leave it out for a one-operand predicate. An explicit `null` is an
  /// operand and is sent as `null`.
  const P(this.operator, this.value, [dynamic other = _predicateUnspecified])
    : _other = other;

  /// The second operand, or null when the predicate has none.
  dynamic get other => hasOther ? _other : null;

  /// Whether the predicate has a second operand, which may be `null`.
  bool get hasOther => !identical(_other, _predicateUnspecified);

  P and_(dynamic arg) => P('and', this, arg);
  P or_(dynamic arg) => P('or', this, arg);

  static P within([
    dynamic a = _predicateUnspecified,
    dynamic b = _predicateUnspecified,
    dynamic c = _predicateUnspecified,
    dynamic d = _predicateUnspecified,
    dynamic e = _predicateUnspecified,
    dynamic f = _predicateUnspecified,
  ]) => P('within', _normalizePredicateArgs([a, b, c, d, e, f]));
  static P without([
    dynamic a = _predicateUnspecified,
    dynamic b = _predicateUnspecified,
    dynamic c = _predicateUnspecified,
    dynamic d = _predicateUnspecified,
    dynamic e = _predicateUnspecified,
    dynamic f = _predicateUnspecified,
  ]) => P('without', _normalizePredicateArgs([a, b, c, d, e, f]));
  static P between(dynamic a, dynamic b) => P('between', a, b);
  static P eq(dynamic a) => P('eq', a);
  static P neq(dynamic a) => P('neq', a);
  static P gt(dynamic a) => P('gt', a);
  static P gte(dynamic a) => P('gte', a);
  static P lt(dynamic a) => P('lt', a);
  static P lte(dynamic a) => P('lte', a);
  static P inside(dynamic a, dynamic b) => P('inside', a, b);
  static P outside(dynamic a, dynamic b) => P('outside', a, b);
  static P not_(dynamic a) => P('not', a);
  static P typeOf(dynamic a) => P('typeOf', a);

  /// Two predicates are equal when they are of the same class and have the
  /// same operator and operands. Operands compare by type as well as value,
  /// as in Java, so `P.gt(1) != P.gt(1.0)`; list operands compare element by
  /// element.
  @override
  bool operator ==(Object o) =>
      o is P &&
      o.runtimeType == runtimeType &&
      o.operator == operator &&
      _operandEquals(o.value, value) &&
      _operandEquals(o._other, _other);

  @override
  int get hashCode => Object.hash(
    runtimeType,
    operator,
    _operandHash(value),
    _operandHash(_other),
  );

  @override
  String toString() {
    final name = operator.endsWith('_')
        ? operator.substring(0, operator.length - 1)
        : operator;
    if (!hasOther) return '$name($value)';
    return '$name($value, $other)';
  }
}

bool _operandEquals(dynamic a, dynamic b) {
  if (a is List && b is List) {
    if (a.length != b.length) return false;
    for (var i = 0; i < a.length; i++) {
      if (!_operandEquals(a[i], b[i])) return false;
    }
    return true;
  }
  return a.runtimeType == b.runtimeType && a == b;
}

int _operandHash(dynamic a) => a is List
    ? Object.hashAll(a.map(_operandHash))
    : Object.hash(a.runtimeType, a);

/// A text predicate. As in Java, a TextP is a [P], so it can be used wherever
/// a predicate is expected.
class TextP extends P {
  const TextP(
    super.operator,
    super.value, [
    super.other = _predicateUnspecified,
  ]);

  /// containing, notContaining, startingWith, notStartingWith, endingWith and
  /// notEndingWith take a String or an anonymous traversal, as Java's TextP
  /// does; regex and notRegex take a String. `null` is sent as `null`.
  static TextP containing(Object? value) =>
      TextP('containing', _textOperand('containing', value, traversal: true));
  static TextP notContaining(Object? value) => TextP(
    'notContaining',
    _textOperand('notContaining', value, traversal: true),
  );
  static TextP startingWith(Object? value) => TextP(
    'startingWith',
    _textOperand('startingWith', value, traversal: true),
  );
  static TextP notStartingWith(Object? value) => TextP(
    'notStartingWith',
    _textOperand('notStartingWith', value, traversal: true),
  );
  static TextP endingWith(Object? value) =>
      TextP('endingWith', _textOperand('endingWith', value, traversal: true));
  static TextP notEndingWith(Object? value) => TextP(
    'notEndingWith',
    _textOperand('notEndingWith', value, traversal: true),
  );
  static TextP regex(Object? value) =>
      TextP('regex', _textOperand('regex', value, traversal: false));
  static TextP notRegex(Object? value) =>
      TextP('notRegex', _textOperand('notRegex', value, traversal: false));

  @override
  String toString() {
    if (!hasOther) return "$operator('$value')";
    return "$operator('$value', '$other')";
  }
}

Object? _textOperand(
  String predicate,
  Object? value, {
  required bool traversal,
}) {
  if (value == null || value is String) return value;
  if (traversal && value is Traversal) return value;
  throw ArgumentError.value(
    value,
    'value',
    'TextP.$predicate takes a String${traversal ? ' or an anonymous '
              'traversal' : ''}, not ${value.runtimeType}',
  );
}

List<dynamic> _normalizePredicateArgs(List<dynamic> args) {
  final values = List<dynamic>.from(args);
  while (values.isNotEmpty && identical(values.last, _predicateUnspecified)) {
    values.removeLast();
  }
  if (values.length == 1 && values.first is List) {
    return values.first as List<dynamic>;
  }
  return values;
}

// ---------------------------------------------------------------------------
// EnumValue
// ---------------------------------------------------------------------------

class EnumValue {
  final String typeName;
  final String elementName;

  const EnumValue(this.typeName, this.elementName);

  dynamic call(dynamic value) =>
      typeName == 'Cardinality' ? CardinalityValue(this, value) : {this: value};

  @override
  String toString() => '$typeName.$elementName';

  @override
  bool operator ==(Object other) =>
      other is EnumValue &&
      typeName == other.typeName &&
      elementName == other.elementName;

  @override
  int get hashCode => Object.hash(typeName, elementName);
}

class CardinalityValue {
  final EnumValue cardinality;
  final dynamic value;

  const CardinalityValue(this.cardinality, this.value);
}

// ---------------------------------------------------------------------------
// Numeric wrappers (match JS driver typed values)
// ---------------------------------------------------------------------------

class GInt {
  final int value;
  const GInt(this.value);
}

class GLong {
  final int value;
  const GLong(this.value);
}

class GFloat {
  final double value;
  const GFloat(this.value);
}

class GDouble {
  final double value;
  const GDouble(this.value);
}

class GShort {
  final int value;
  const GShort(this.value);
}

class GByte {
  final int value;
  const GByte(this.value);
}

/// Wraps a single Unicode code point so it serialises as GraphBinary `char`
/// (type 0x80) rather than as a `string`. GremlinLang renders it as a char
/// literal such as `'a'c`, which holds one Java `char`: a code point outside
/// 0x0000-0xFFFF, or a surrogate (0xD800-0xDFFF), throws an [ArgumentError]
/// when the step is added.
class GChar {
  final int codePoint;
  const GChar(this.codePoint);

  String toStr() => String.fromCharCode(codePoint);

  @override
  String toString() => toStr();
}

/// A Gremlin `BigDecimal`: the value is `unscaled * 10^-scale`, as in Java's
/// `BigDecimal`, so `GDecimal(2, BigInt.from(5))` is `0.05`.
class GDecimal {
  final int scale;
  final BigInt unscaled;
  const GDecimal(this.scale, this.unscaled);

  static final _decimal = RegExp(
    r'^[+-]?(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$',
  );

  /// Parses a decimal such as `123.45`, `-0.05`, `.5` or `12E2` the way Java's
  /// `new BigDecimal(String)` does: [scale] is the number of fraction digits
  /// minus the exponent, so `0.00` keeps scale 2 and `12E2` has scale -2.
  /// Throws a [FormatException] for any other string.
  static GDecimal parse(String source) {
    final match = _decimal.firstMatch(source);
    if (match == null) {
      throw FormatException('Invalid decimal', source);
    }
    final integer = match.group(1) ?? '';
    final fraction = match.group(2) ?? match.group(3) ?? '';
    final exponent = match.group(4) == null ? 0 : int.tryParse(match.group(4)!);
    final scale = exponent == null ? null : fraction.length - exponent;
    if (scale == null || scale < -2147483648 || scale > 2147483647) {
      throw FormatException('Decimal exponent out of range', source);
    }
    final sign = source.startsWith('-') ? '-' : '';
    return GDecimal(scale, BigInt.parse('$sign$integer$fraction'));
  }

  double toDouble() => unscaled.toDouble() / _pow10(scale);

  static double _pow10(int n) {
    double r = 1.0;
    for (var i = 0; i < n; i++) {
      r *= 10.0;
    }
    return r;
  }

  @override
  String toString() => 'GDecimal($unscaled e-$scale)';
}

// ---------------------------------------------------------------------------
// Enum singletons (mirrors JS driver exports)
// ---------------------------------------------------------------------------

EnumValue _e(String type, String name) => EnumValue(type, name);

final barrier = (normSack: _e('Barrier', 'normSack'));
final cardinality = (
  list: _e('Cardinality', 'list'),
  set_: _e('Cardinality', 'set'),
  single: _e('Cardinality', 'single'),
);
final column = (keys: _e('Column', 'keys'), values: _e('Column', 'values'));
final direction = (
  // ignore: non_constant_identifier_names
  BOTH: _e('Direction', 'BOTH'),
  // ignore: non_constant_identifier_names
  IN: _e('Direction', 'IN'),
  // ignore: non_constant_identifier_names
  OUT: _e('Direction', 'OUT'),
  both: _e('Direction', 'BOTH'),
  in_: _e('Direction', 'IN'),
  out: _e('Direction', 'OUT'),
);
final gtype = (
  // ignore: non_constant_identifier_names
  BOOLEAN: _e('GType', 'BOOLEAN'),
  // ignore: non_constant_identifier_names
  BIGDECIMAL: _e('GType', 'BIGDECIMAL'),
  // ignore: non_constant_identifier_names
  BIGINT: _e('GType', 'BIGINT'),
  // ignore: non_constant_identifier_names
  BINARY: _e('GType', 'BINARY'),
  // ignore: non_constant_identifier_names
  BYTE: _e('GType', 'BYTE'),
  // ignore: non_constant_identifier_names
  CHAR: _e('GType', 'CHAR'),
  // ignore: non_constant_identifier_names
  DATETIME: _e('GType', 'DATETIME'),
  // ignore: non_constant_identifier_names
  DOUBLE: _e('GType', 'DOUBLE'),
  // ignore: non_constant_identifier_names
  DURATION: _e('GType', 'DURATION'),
  // ignore: non_constant_identifier_names
  FLOAT: _e('GType', 'FLOAT'),
  // ignore: non_constant_identifier_names
  GRAPH: _e('GType', 'GRAPH'),
  // ignore: non_constant_identifier_names
  INTEGER: _e('GType', 'INTEGER'),
  // ignore: non_constant_identifier_names
  INT: _e('GType', 'INT'),
  // ignore: non_constant_identifier_names
  LIST: _e('GType', 'LIST'),
  // ignore: non_constant_identifier_names
  LONG: _e('GType', 'LONG'),
  // ignore: non_constant_identifier_names
  MAP: _e('GType', 'MAP'),
  // ignore: non_constant_identifier_names
  NULL: _e('GType', 'NULL'),
  // ignore: non_constant_identifier_names
  PATH: _e('GType', 'PATH'),
  // ignore: non_constant_identifier_names
  PROPERTY: _e('GType', 'PROPERTY'),
  // ignore: non_constant_identifier_names
  SET: _e('GType', 'SET'),
  // ignore: non_constant_identifier_names
  SHORT: _e('GType', 'SHORT'),
  // ignore: non_constant_identifier_names
  STRING: _e('GType', 'STRING'),
  // ignore: non_constant_identifier_names
  TREE: _e('GType', 'TREE'),
  // ignore: non_constant_identifier_names
  UUID: _e('GType', 'UUID'),
  // ignore: non_constant_identifier_names
  VPROPERTY: _e('GType', 'VPROPERTY'),
  // ignore: non_constant_identifier_names
  VERTEX: _e('GType', 'VERTEX'),
  // ignore: non_constant_identifier_names
  VERTEXPROPERTY: _e('GType', 'VERTEXPROPERTY'),
  // ignore: non_constant_identifier_names
  EDGE: _e('GType', 'EDGE'),
);
final dt = (
  second: _e('DT', 'second'),
  minute: _e('DT', 'minute'),
  hour: _e('DT', 'hour'),
  day: _e('DT', 'day'),
);
final merge = (
  onCreate: _e('Merge', 'onCreate'),
  onMatch: _e('Merge', 'onMatch'),
  outV: _e('Merge', 'outV'),
  inV: _e('Merge', 'inV'),
);
final operator_ = (
  addAll: _e('Operator', 'addAll'),
  and_: _e('Operator', 'and'),
  assign: _e('Operator', 'assign'),
  div: _e('Operator', 'div'),
  max: _e('Operator', 'max'),
  min: _e('Operator', 'min'),
  minus: _e('Operator', 'minus'),
  mult: _e('Operator', 'mult'),
  or_: _e('Operator', 'or'),
  sum: _e('Operator', 'sum'),
  sumLong: _e('Operator', 'sumLong'),
);
final order = (
  asc: _e('Order', 'asc'),
  desc: _e('Order', 'desc'),
  shuffle: _e('Order', 'shuffle'),
);
final pop = (
  all: _e('Pop', 'all'),
  first: _e('Pop', 'first'),
  last: _e('Pop', 'last'),
  mixed: _e('Pop', 'mixed'),
);
final scope = (global: _e('Scope', 'global'), local: _e('Scope', 'local'));
final t = (
  id: _e('T', 'id'),
  key: _e('T', 'key'),
  key_: _e('T', 'key'),
  label: _e('T', 'label'),
  value: _e('T', 'value'),
  value_: _e('T', 'value'),
);
final pick = (
  any: _e('Pick', 'any'),
  none: _e('Pick', 'none'),
  unproductive: _e('Pick', 'unproductive'),
);

const withOptions = (
  tokens: '~tinkerpop.valueMap.tokens',
  none: 0,
  ids: 1,
  labels: 2,
  keys: 4,
  values: 8,
  all: 15,
  indexer: '~tinkerpop.index.indexer',
  list: 0,
  map: 1,
  map_: 1,
);
// ignore: constant_identifier_names
const WithOptions = withOptions;

// ignore: constant_identifier_names
const IO = (
  reader: '~tinkerpop.io.reader',
  writer: '~tinkerpop.io.writer',
  gryo: 'gryo',
  graphson: 'graphson',
  graphml: 'graphml',
);
