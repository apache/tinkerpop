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

import 'dart:collection';

class Graph {
  final List<Vertex> vertices;
  final List<Edge> edges;

  Graph([Iterable<Vertex>? vertices, Iterable<Edge>? edges])
    : vertices = List<Vertex>.from(vertices ?? const <Vertex>[]),
      edges = List<Edge>.from(edges ?? const <Edge>[]);

  @override
  String toString() => 'graph[vertices: $vertices, edges: $edges]';
}

/// A recursive, insertion-ordered tree returned by the Gremlin `tree()` step.
///
/// Tree implements [Map] operations while retaining its distinct GraphBinary
/// type during serialization.
class Tree extends MapBase<dynamic, Tree> {
  final Map<dynamic, Tree> _children;

  Tree([Map<dynamic, Tree>? children])
    : _children = LinkedHashMap<dynamic, Tree>.from(children ?? const {});

  @override
  Tree? operator [](Object? key) => _children[key];

  @override
  void operator []=(dynamic key, Tree value) {
    _children[key] = value;
  }

  @override
  void clear() => _children.clear();

  @override
  Iterable<dynamic> get keys => _children.keys;

  @override
  Tree? remove(Object? key) => _children.remove(key);

  @override
  String toString() => 'tree$_children';
}

/// A graph element. [labels] is an unmodifiable, insertion-ordered copy of the
/// labels it was built with: a vertex can have several labels or none.
abstract class Element {
  final dynamic id;
  final Set<String> labels;
  final List<dynamic> properties;

  Element(this.id, Iterable<String> labels, [this.properties = const []])
    : labels = Set<String>.unmodifiable(labels);

  /// The first of [labels], or '' when there is none, as Java's
  /// `Element.label()` returns.
  @Deprecated('Use labels')
  String get label => labels.isEmpty ? '' : labels.first;

  @override
  bool operator ==(Object other) =>
      runtimeType == other.runtimeType && other is Element && id == other.id;

  @override
  int get hashCode => Object.hash(runtimeType, id);
}

class Vertex extends Element {
  Vertex(
    dynamic id, {
    required Iterable<String> labels,
    List<dynamic> properties = const [],
  }) : super(id, labels, properties);

  @override
  String toString() => 'v[$id]';
}

class Edge extends Element {
  final Vertex outV;
  final Vertex inV;

  Edge(
    dynamic id,
    this.outV,
    this.inV, {
    required Iterable<String> labels,
    List<dynamic> properties = const [],
  }) : super(id, labels, properties);

  @override
  String toString() =>
      'e[$id][${outV.id}-${labels.isEmpty ? '' : labels.first}->${inV.id}]';
}

class VertexProperty extends Element {
  final dynamic value;
  String get key => labels.first;

  VertexProperty(
    dynamic id,
    String key,
    this.value, {
    List<dynamic> properties = const [],
  }) : super(id, [key], properties);

  @override
  String toString() => 'vp[$key->$value]';
}

class Property<R> {
  final String key;
  final R value;

  const Property(this.key, this.value);

  @override
  bool operator ==(Object other) =>
      other is Property && key == other.key && value == other.value;

  @override
  int get hashCode => Object.hash(key, value);

  @override
  String toString() => 'p[$key->$value]';
}

class Path {
  final List<List<String>> labels;
  final List<dynamic> objects;

  const Path(this.labels, this.objects);

  @override
  String toString() => 'path[${objects.join(', ')}]';

  @override
  bool operator ==(Object other) {
    if (other is! Path) return false;
    if (identical(this, other)) return true;
    if (objects.length != other.objects.length) return false;
    for (int i = 0; i < objects.length; i++) {
      if (objects[i] != other.objects[i]) return false;
    }
    if (labels.length != other.labels.length) return false;
    for (int i = 0; i < labels.length; i++) {
      final a = labels[i], b = other.labels[i];
      if (a.length != b.length) return false;
      for (int j = 0; j < a.length; j++) {
        if (a[j] != b[j]) return false;
      }
    }
    return true;
  }

  @override
  int get hashCode =>
      Object.hashAll([...objects, for (final l in labels) Object.hashAll(l)]);
}
