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

import 'package:gremlin_dart/gremlin_dart.dart';
import 'package:test/test.dart';

void main() {
  group(
    'Vertex, Edge, VertexProperty, Property and Path test equality, hashCode '
    'and path access',
    () {
      final marko = Vertex(1, labels: ['person']);
      final lop = Vertex(3, labels: ['software']);

      group('Vertex', () {
        test('vertices with the same id are equal whatever their labels and '
            'properties', () {
          final other = Vertex(
            1,
            labels: ['animal'],
            properties: [VertexProperty(9, 'name', 'x')],
          );
          expect(marko, other);
          expect(marko.hashCode, other.hashCode);
          expect(marko, isNot(Vertex(2, labels: ['person'])));
          expect(marko, isNot(Vertex('1', labels: ['person'])));
        });

        test('a vertex is not equal to an edge or vertex property with its '
            'id', () {
          expect(marko, isNot(Edge(1, marko, lop, labels: ['created'])));
          expect(marko, isNot(VertexProperty(1, 'name', 'marko')));
        });

        test('labels keep their order and cannot be modified', () {
          final v = Vertex(1, labels: ['b', 'a']);
          expect(v.labels, ['b', 'a']);
          expect(() => v.labels.add('c'), throwsUnsupportedError);
          expect(Vertex(1, labels: []).labels, isEmpty);
        });
      });

      group('Edge', () {
        test('edges with the same id are equal whatever their ends and '
            'labels', () {
          final e = Edge(9, marko, lop, labels: ['created']);
          final other = Edge(9, lop, marko, labels: ['knows']);
          expect(e, other);
          expect(e.hashCode, other.hashCode);
          expect(e, isNot(Edge(10, marko, lop, labels: ['created'])));
        });

        test('outV, inV and toString give the ends', () {
          final e = Edge(9, marko, lop, labels: ['created']);
          expect(e.outV, same(marko));
          expect(e.inV, same(lop));
          expect(e.toString(), 'e[9][1-created->3]');
        });
      });

      group('VertexProperty', () {
        test('vertex properties with the same id are equal', () {
          final vp = VertexProperty(5, 'name', 'marko');
          final other = VertexProperty(5, 'alias', 'm');
          expect(vp, other);
          expect(vp.hashCode, other.hashCode);
          expect(vp, isNot(VertexProperty(6, 'name', 'marko')));
        });

        test('key, value and meta-properties', () {
          final meta = Property('since', 2009);
          final vp = VertexProperty(5, 'name', 'marko', properties: [meta]);
          expect(vp.key, 'name');
          expect(vp.labels, ['name']);
          expect(vp.value, 'marko');
          expect(vp.properties, [meta]);
          expect(vp.toString(), 'vp[name->marko]');
        });
      });

      group('Property', () {
        test('properties with the same key and value are equal', () {
          expect(const Property('w', 0.5), const Property('w', 0.5));
          expect(
            const Property('w', 0.5).hashCode,
            const Property('w', 0.5).hashCode,
          );
          expect(const Property('w', 0.5), isNot(const Property('w', 0.4)));
          expect(const Property('w', 0.5), isNot(const Property('v', 0.5)));
          expect(const Property('w', 0.5).toString(), 'p[w->0.5]');
        });
      });

      group('Path', () {
        final path = Path(
          [
            ['a'],
            [],
            ['c', 'd'],
          ],
          [marko, 'knows', lop],
        );

        test('paths with equal labels and objects are equal', () {
          final other = Path(
            [
              ['a'],
              [],
              ['c', 'd'],
            ],
            [Vertex(1, labels: []), 'knows', Vertex(3, labels: [])],
          );
          expect(path, other);
          expect(path.hashCode, other.hashCode);
        });

        test('paths differing in an object or a label are not equal', () {
          expect(
            path,
            isNot(
              Path(
                [
                  ['a'],
                  [],
                  ['c', 'd'],
                ],
                [marko, 'created', lop],
              ),
            ),
          );
          expect(
            path,
            isNot(
              Path(
                [
                  ['a'],
                  [],
                  ['c'],
                ],
                [marko, 'knows', lop],
              ),
            ),
          );
          expect(
            path,
            isNot(
              Path(
                [
                  ['a'],
                  [],
                ],
                [marko, 'knows'],
              ),
            ),
          );
        });

        test('objects and labels are read by step index', () {
          expect(path.objects, hasLength(3));
          expect(path.objects[0], same(marko));
          expect(path.objects[2], same(lop));
          expect(path.labels[0], ['a']);
          expect(path.labels[1], isEmpty);
          expect(path.labels[2], ['c', 'd']);
          expect(path.toString(), 'path[v[1], knows, v[3]]');
        });

        test('the object of a label is at the index of the labels that hold '
            'it', () {
          Object? byLabel(String label) =>
              path.objects[path.labels.indexWhere((l) => l.contains(label))];
          expect(byLabel('a'), same(marko));
          expect(byLabel('d'), same(lop));
        });
      });
    },
  );
}
