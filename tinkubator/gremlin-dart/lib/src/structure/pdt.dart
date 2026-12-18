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

import 'package:uuid/uuid_value.dart';

import '../process/traversal.dart';
import 'graph.dart';

/// A provider-defined composite type: a type name and a map of fields.
///
/// The driver reads a GraphBinary CompositePDT whose name has no adapter in
/// the [PdtRegistry] as a [CompositePdt], and writes one as it is.
final class CompositePdt {
  /// The provider's name for the type.
  final String name;

  /// The fields of the value, an unmodifiable copy of the map it was built
  /// with.
  final Map<String, dynamic> fields;

  CompositePdt(this.name, Map<String, dynamic> fields)
    : fields = Map<String, dynamic>.unmodifiable(fields);

  @override
  String toString() => 'CompositePdt($name, $fields)';
}

/// A provider-defined primitive type: a type name and the value as a string.
///
/// The driver reads a GraphBinary PrimitivePDT whose name has no adapter in
/// the [PdtRegistry] as a [PrimitivePdt], and writes one as it is.
final class PrimitivePdt {
  /// The provider's name for the type.
  final String name;

  /// The value in its string form.
  final String value;

  PrimitivePdt(this.name, this.value);

  @override
  String toString() => 'PrimitivePdt($name, $value)';
}

/// Maps provider-defined type names to Dart types, for reading and writing.
///
/// Pass a registry as `ConnectionOptions.pdtRegistry`. A CompositePDT or a
/// PrimitivePDT read under a registered name is converted with `fromFields`
/// or `parse`, after any provider-defined types among its fields; an
/// unregistered name is read as a [CompositePdt] or a [PrimitivePdt]. A
/// callback that throws while reading fails the response with a
/// [FormatException].
///
/// A value is written through an adapter when its exact `runtimeType` is the
/// registered type `R`: a subclass of `R`, or a class implementing an
/// interface `R`, is not matched, and writing a value with no adapter and no
/// GraphBinary type throws an [ArgumentError]. A callback that throws while
/// writing gives an [ArgumentError] before anything is sent.
///
/// ```dart
/// final registry = PdtRegistry()
///   ..register<Point>(
///     'Point',
///     fromFields: (f) => Point(f['x'] as int, f['y'] as int),
///     toFields: (p) => {'x': p.x, 'y': p.y},
///   );
/// ```
final class PdtRegistry {
  final Map<String, _Adapter> _byName = {};
  final Map<Type, _Adapter> _byType = {};

  /// Registers a composite type [name] read and written as [R].
  ///
  /// Throws an [ArgumentError], leaving the registry unchanged, when [name] is
  /// empty or already registered, when [R] is already registered, or when [R]
  /// is `Object`, `Never` or a subtype of a type the driver writes natively
  /// (such as `num`, `String`, `Iterable`, `Map` or a graph element), whose
  /// adapter could never be used.
  void register<R extends Object>(
    String name, {
    required R Function(Map<String, dynamic> fields) fromFields,
    required Map<String, dynamic> Function(R value) toFields,
  }) {
    _checkRegistration<R>(name);
    _add(R, _CompositeAdapter<R>(name, fromFields, toFields));
  }

  /// Registers a primitive type [name] read and written as [R], with the same
  /// rules as [register].
  void registerPrimitive<R extends Object>(
    String name, {
    required R Function(String value) parse,
    required String Function(R value) format,
  }) {
    _checkRegistration<R>(name);
    _add(R, _PrimitiveAdapter<R>(name, parse, format));
  }

  void _add(Type type, _Adapter adapter) {
    _byName[adapter.name] = adapter;
    _byType[type] = adapter;
  }

  void _checkRegistration<R extends Object>(String name) {
    if (name.isEmpty) {
      throw ArgumentError.value(name, 'name', 'must not be empty');
    }
    if (_byName.containsKey(name)) {
      throw ArgumentError.value(name, 'name', 'is already registered');
    }
    if (_byType.containsKey(R)) {
      throw ArgumentError.value(R, 'R', 'is already registered');
    }
    if (R == Object) {
      throw ArgumentError.value(
        R,
        'R',
        'must be a type more specific than Object',
      );
    }
    // Only Never makes a List<R> a List<Never>.
    if (<R>[] is List<Never>) {
      throw ArgumentError.value(R, 'R', 'must not be Never');
    }
    for (final native in _nativeChecks) {
      if (native.matches<R>()) {
        throw ArgumentError.value(
          R,
          'R',
          'is a ${native.name}, which GraphBinary writes natively',
        );
      }
    }
  }
}

final class _NativeCheck<X> {
  final String name;
  const _NativeCheck(this.name);
  bool matches<R>() => <R>[] is List<X>;
}

// The types the writer serializes before it looks for an adapter.
const List<_NativeCheck<dynamic>> _nativeChecks = [
  _NativeCheck<bool>('bool'),
  _NativeCheck<num>('num'),
  _NativeCheck<String>('String'),
  _NativeCheck<BigInt>('BigInt'),
  _NativeCheck<DateTime>('DateTime'),
  _NativeCheck<Duration>('Duration'),
  _NativeCheck<Iterable<dynamic>>('Iterable'),
  _NativeCheck<Map<dynamic, dynamic>>('Map'),
  _NativeCheck<UuidValue>('UuidValue'),
  _NativeCheck<Graph>('Graph'),
  _NativeCheck<Tree>('Tree'),
  _NativeCheck<Element>('Element'),
  _NativeCheck<Property<dynamic>>('Property'),
  _NativeCheck<Path>('Path'),
  _NativeCheck<GInt>('GInt'),
  _NativeCheck<GLong>('GLong'),
  _NativeCheck<GFloat>('GFloat'),
  _NativeCheck<GDouble>('GDouble'),
  _NativeCheck<GShort>('GShort'),
  _NativeCheck<GByte>('GByte'),
  _NativeCheck<GChar>('GChar'),
  _NativeCheck<GDecimal>('GDecimal'),
  _NativeCheck<GDuration>('GDuration'),
  _NativeCheck<GDateTime>('GDateTime'),
  _NativeCheck<GremlinEnum>('GremlinEnum'),
  _NativeCheck<CardinalityValue>('CardinalityValue'),
  _NativeCheck<CompositePdt>('CompositePdt'),
  _NativeCheck<PrimitivePdt>('PrimitivePdt'),
];

sealed class _Adapter {
  final String name;
  _Adapter(this.name);
}

final class _CompositeAdapter<R extends Object> extends _Adapter {
  final R Function(Map<String, dynamic> fields) _fromFields;
  final Map<String, dynamic> Function(R value) _toFields;

  _CompositeAdapter(super.name, this._fromFields, this._toFields);

  Object fromFields(Map<String, dynamic> fields) => _fromFields(fields);
  Map<String, dynamic> toFields(Object value) => _toFields(value as R);
}

final class _PrimitiveAdapter<R extends Object> extends _Adapter {
  final R Function(String value) _parse;
  final String Function(R value) _format;

  _PrimitiveAdapter(super.name, this._parse, this._format);

  Object parse(String value) => _parse(value);
  String format(Object value) => _format(value as R);
}

/// The value [pdt] is read as: the result of its adapter in [registry], or
/// [pdt] itself when its name has none. Throws a [FormatException] when the
/// adapter throws, or when the name is registered for the other kind of PDT.
///
/// Internal to the package; the GraphBinary reader calls it.
Object readPdt(PdtRegistry? registry, Object pdt) {
  final name = switch (pdt) {
    CompositePdt(:final name) => name,
    PrimitivePdt(:final name) => name,
    _ => throw ArgumentError.value(pdt, 'pdt', 'is not a PDT'),
  };
  final adapter = registry?._byName[name];
  if (adapter == null) return pdt;
  try {
    switch ((adapter, pdt)) {
      case (_CompositeAdapter adapter, CompositePdt pdt):
        return adapter.fromFields(Map<String, dynamic>.of(pdt.fields));
      case (_PrimitiveAdapter adapter, PrimitivePdt pdt):
        return adapter.parse(pdt.value);
    }
  } catch (e) {
    throw FormatException('PDT adapter for $name failed: $e');
  }
  final kind = pdt is CompositePdt ? 'composite' : 'primitive';
  throw FormatException(
    'GraphBinary $kind PDT $name is registered as the other kind of PDT',
  );
}

/// The [CompositePdt] or [PrimitivePdt] that [value] is written as through
/// its adapter in [registry], matched by its exact `runtimeType`, or null
/// when it has none. Throws an [ArgumentError] when the adapter throws.
///
/// Internal to the package; the GraphBinary writer calls it.
Object? writablePdt(PdtRegistry? registry, Object value) {
  final adapter = registry?._byType[value.runtimeType];
  if (adapter == null) return null;
  try {
    return switch (adapter) {
      _CompositeAdapter() => CompositePdt(
        adapter.name,
        adapter.toFields(value),
      ),
      _PrimitiveAdapter() => PrimitivePdt(adapter.name, adapter.format(value)),
    };
  } catch (e) {
    throw ArgumentError('PDT adapter for ${adapter.name} failed: $e');
  }
}
