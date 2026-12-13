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

import 'dart:typed_data';

/// A named parameter: a step argument that is sent as the variable [name] in
/// the gremlin text and as [value] in the request's parameters, as Java's
/// `GValue` is. A GValue cannot hold another GValue.
class GValue<V> {
  final String name;
  final V value;

  GValue(this.name, this.value) {
    if (value is GValue) {
      throw ArgumentError.value(
        value,
        'value',
        'A GValue cannot hold another GValue',
      );
    }
  }

  @override
  String toString() => 'GValue($name, $value)';
}

final _validName = RegExp(r'^[\p{L}_$][\p{L}\p{Nd}_$]*$', unicode: true);

/// Throws an [ArgumentError] when [name] is not a valid parameter name.
void checkParameterName(String name) {
  if (!_validName.hasMatch(name)) {
    throw ArgumentError.value(name, 'name', 'Invalid parameter name');
  }
}

/// Adds the parameter [name] with [value] to [into]. Throws an
/// [ArgumentError] when [name] is already in [into] or in [existing] with a
/// different value. Values compare by type as well as value, recursively, so
/// `1` and `1.0` differ.
void addParameter(
  Map<String, dynamic> into,
  Map<String, dynamic> existing,
  String name,
  dynamic value,
) {
  for (final map in [existing, into]) {
    if (map.containsKey(name) && !_sameValue(map[name], value)) {
      throw ArgumentError.value(
        name,
        'name',
        'Parameter already defined with a different value',
      );
    }
  }
  into[name] = value;
}

// Dart's == and Set or Map lookup treat 1 and 1.0 as equal, so collections are
// compared here element by element.
bool _sameValue(dynamic a, dynamic b) {
  if (a is List && b is List) {
    if ((a is Uint8List) != (b is Uint8List) || a.length != b.length) {
      return false;
    }
    for (var i = 0; i < a.length; i++) {
      if (!_sameValue(a[i], b[i])) return false;
    }
    return true;
  }
  if (a is Map && b is Map) {
    if (a.length != b.length) return false;
    return _matchOneToOne(
      a.entries.toList(),
      b.entries.toList(),
      (x, y) => _sameValue(x.key, y.key) && _sameValue(x.value, y.value),
    );
  }
  if (a is Set && b is Set) {
    if (a.length != b.length) return false;
    return _matchOneToOne(a.toList(), b.toList(), _sameValue);
  }
  if (a is List || a is Map || a is Set || b is List || b is Map || b is Set) {
    return false;
  }
  return a.runtimeType == b.runtimeType && a == b;
}

// Whether each element of [a] matches a different element of [b].
bool _matchOneToOne<E>(List<E> a, List<E> b, bool Function(E, E) same) {
  final unmatched = List.of(b);
  for (final x in a) {
    final i = unmatched.indexWhere((y) => same(x, y));
    if (i < 0) return false;
    unmatched.removeAt(i);
  }
  return true;
}
