/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

/**
 * @fileoverview Tests that every kind of value the driver returns renders as JSON without failing or losing content.
 */

import { Effect } from 'effect';
import { process, structure } from 'gremlin';
import { parseGremlinResultsWithMetadata, renderValue } from '../src/utils/result-parser.js';

const { Vertex, Edge, VertexProperty, Property, Path, Tree } = structure;

const roundTrip = (value: unknown) => JSON.parse(JSON.stringify(renderValue(value)));

describe('renderValue', () => {
  it('passes JSON values through', () => {
    expect(roundTrip([1, 'a', true, null, { a: [1.5] }])).toEqual([
      1,
      'a',
      true,
      null,
      { a: [1.5] },
    ]);
  });

  it('renders the values JSON has no form for without failing', () => {
    expect(roundTrip(new Date('2024-04-02T09:15:00Z'))).toBe('2024-04-02T09:15:00.000Z');
    expect(roundTrip(new Set(['a', 'b']))).toEqual(['a', 'b']);
    expect(roundTrip(2n ** 60n)).toBe('1152921504606846976');
    expect(roundTrip([2n ** 60n])).toEqual(['1152921504606846976']);
    expect(roundTrip(Number.NaN)).toBe('NaN');
    expect(roundTrip(Number.POSITIVE_INFINITY)).toBe('Infinity');
    expect(roundTrip(Buffer.from('hi'))).toBe('aGk=');
    expect(roundTrip(undefined)).toBeNull();
  });

  it('keeps what a map holds, whatever is nested in it', () => {
    const map = new Map<string, unknown>([
      ['placed', new Date('2024-04-02T09:15:00Z')],
      ['tags', new Set(['x'])],
      ['big', 2n ** 60n],
    ]);
    expect(roundTrip(map)).toEqual({
      placed: '2024-04-02T09:15:00.000Z',
      tags: ['x'],
      big: '1152921504606846976',
    });
  });

  it('writes element and enum keys by name, so groupCount() by vertex keeps every count', () => {
    const counts = new Map<unknown, number>([
      [new Vertex(1, 'person'), 3],
      [new Vertex(2, 'person'), 5],
    ]);
    expect(roundTrip(counts)).toEqual({ '1': 3, '2': 5 });
    const elementMap = new Map<unknown, unknown>([
      [process.T.id, 1],
      [process.T.label, 'airport'],
      ['type', 'airport'],
    ]);
    expect(roundTrip(elementMap)).toEqual({ id: 1, label: 'airport', type: 'airport' });
  });

  it('lists the entries of a map whose keys would collide as text', () => {
    const map = new Map<unknown, string>([
      [1, 'number'],
      ['1', 'string'],
    ]);
    expect(roundTrip(map)).toEqual([
      { key: 1, value: 'number' },
      { key: '1', value: 'string' },
    ]);
  });

  it('keeps the shapes of graph elements and paths', () => {
    const marko = new Vertex(1, 'person', [new VertexProperty(10, 'name', 'marko')]);
    const lop = new Vertex(3, 'software');
    expect(roundTrip(marko)).toEqual({
      id: 1,
      label: 'person',
      properties: [{ key: 'name', value: 'marko', type: 'property' }],
      type: 'vertex',
    });
    expect(
      roundTrip(new Edge(9, marko, 'created', lop, [new Property('weight', 0.4)]))
    ).toMatchObject({
      id: 9,
      label: 'created',
      inV: { id: 3, label: 'software', type: 'vertex' },
      outV: { id: 1, type: 'vertex' },
      properties: [{ key: 'weight', value: 0.4, type: 'property' }],
      type: 'edge',
    });
    expect(roundTrip(new Path([['a'], []], [marko, 'lop']))).toMatchObject({
      labels: [['a'], []],
      objects: [{ id: 1, type: 'vertex' }, 'lop'],
      type: 'path',
    });
  });

  it('keeps every label of a multi-label vertex', () => {
    expect(roundTrip(new Vertex(1, ['animal', 'bird']))).toMatchObject({
      label: 'animal',
      labels: ['animal', 'bird'],
    });
  });

  it('renders a tree as its nodes and their children', () => {
    const tree = new Tree('marko');
    tree.childAt('marko').getOrCreateChild('lop');
    expect(roundTrip(tree)).toEqual([{ key: 'marko', children: [{ key: 'lop', children: [] }] }]);
  });
});

describe('parseGremlinResultsWithMetadata', () => {
  it('renders results that used to fail and still describes them', async () => {
    const { results, metadata } = await Effect.runPromise(
      parseGremlinResultsWithMetadata([new Date('2024-04-02T09:15:00Z'), new Set([1]), 2n ** 60n])
    );
    expect(results).toEqual(['2024-04-02T09:15:00.000Z', [1], '1152921504606846976']);
    expect(metadata.totalCount).toBe(3);
    expect(() => JSON.stringify(results)).not.toThrow();
  });
});
