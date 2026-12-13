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
  final dynamic other;

  const P(this.operator, this.value, this.other);

  P and_(dynamic arg) => P('and', this, arg);
  P or_(dynamic arg) => P('or', this, arg);

  static P within([
    dynamic a = _predicateUnspecified,
    dynamic b = _predicateUnspecified,
    dynamic c = _predicateUnspecified,
    dynamic d = _predicateUnspecified,
    dynamic e = _predicateUnspecified,
    dynamic f = _predicateUnspecified,
  ]) => P('within', _normalizePredicateArgs([a, b, c, d, e, f]), null);
  static P without([
    dynamic a = _predicateUnspecified,
    dynamic b = _predicateUnspecified,
    dynamic c = _predicateUnspecified,
    dynamic d = _predicateUnspecified,
    dynamic e = _predicateUnspecified,
    dynamic f = _predicateUnspecified,
  ]) => P('without', _normalizePredicateArgs([a, b, c, d, e, f]), null);
  static P between(dynamic a, dynamic b) => P('between', a, b);
  static P eq(dynamic a) => P('eq', a, null);
  static P neq(dynamic a) => P('neq', a, null);
  static P gt(dynamic a) => P('gt', a, null);
  static P gte(dynamic a) => P('gte', a, null);
  static P lt(dynamic a) => P('lt', a, null);
  static P lte(dynamic a) => P('lte', a, null);
  static P inside(dynamic a, dynamic b) => P('inside', a, b);
  static P outside(dynamic a, dynamic b) => P('outside', a, b);
  static P not_(dynamic a) => P('not', a, null);
  static P test(dynamic a) => P('test', a, null);
  static P typeOf(dynamic a) => P('typeOf', a, null);

  @override
  String toString() {
    final name = operator.endsWith('_')
        ? operator.substring(0, operator.length - 1)
        : operator;
    if (other == null) return '$name($value)';
    return '$name($value, $other)';
  }
}

class TextP {
  final String operator;
  final dynamic value;
  final dynamic other;

  const TextP(this.operator, this.value, [this.other]);

  P and_(dynamic arg) => P('and', this, arg);
  P or_(dynamic arg) => P('or', this, arg);

  static TextP containing(String a) => TextP('containing', a);
  static TextP notContaining(String a) => TextP('notContaining', a);
  static TextP startingWith(String a) => TextP('startingWith', a);
  static TextP notStartingWith(String a) => TextP('notStartingWith', a);
  static TextP endingWith(String a) => TextP('endingWith', a);
  static TextP notEndingWith(String a) => TextP('notEndingWith', a);
  static TextP regex(String a) => TextP('regex', a);
  static TextP notRegex(String a) => TextP('notRegex', a);

  @override
  String toString() {
    if (other == null) return "$operator('$value')";
    return "$operator('$value', '$other')";
  }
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
/// (type 0x80) rather than as a `string`.
class GChar {
  final int codePoint;
  const GChar(this.codePoint);

  String toStr() => String.fromCharCode(codePoint);

  @override
  String toString() => toStr();
}

class GDecimal {
  final int scale;
  final BigInt unscaled;
  const GDecimal(this.scale, this.unscaled);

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

/// Preserves a gremlin-lang literal exactly as parsed when there is no native
/// Dart representation or when fidelity is more important than normalization.
class GremlinRawLiteral {
  final String text;

  const GremlinRawLiteral(this.text);

  @override
  String toString() => text;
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
