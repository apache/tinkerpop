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
 * @fileoverview Tests for the validator's units, their marking and the completeness pass.
 */

import { describe, it, expect } from '@jest/globals';
import { parseQuery, type ParsedQuery, type ParseNode } from '../src/validation/parse.js';
import {
  collectUnits,
  completenessPass,
  enclosingStep,
  UnitClass,
  UnitMarks,
  type ReferenceTemplate,
} from '../src/validation/units.js';

function parsed(query: string): ParsedQuery {
  const result = parseQuery(query);
  expect(result.errors).toEqual([]);
  return result;
}

function findAll(node: ParseNode, className: string, found: ParseNode[] = []): ParseNode[] {
  if (node.className === className) {
    found.push(node);
  }
  for (let i = 0; i < node.getChildCount(); i++) {
    findAll(node.getChild(i)!, className, found);
  }
  return found;
}

function find(node: ParseNode, className: string): ParseNode {
  const found = findAll(node, className);
  expect(found).toHaveLength(1);
  return found[0]!;
}

function units(query: string): string[] {
  return collectUnits(parsed(query)).map(unit => `${unit.type} ${unit.token.text}`);
}

const vertexLabel: ReferenceTemplate = {
  as: 'label',
  kind: 'vertex',
  rule: 'schema',
  step: 'hasLabel',
};

describe('units', () => {
  it('finds one string unit in has()', () => {
    expect(units("g.V().has('name')")).toEqual(["S 'name'"]);
  });

  it('finds string and map-key units of a map', () => {
    expect(units("g.mergeV([(T.label):'person', name:'x', ('age'):1, 1:'y'])")).toEqual([
      'K (',
      "S 'person'",
      'K name',
      "S 'x'",
      "S 'age'",
      'K 1',
      "S 'y'",
    ]);
  });

  it('finds a null unit in a string position', () => {
    expect(units('g.V().hasLabel(null)')).toEqual(['N null']);
  });

  it('finds a string unit and a variable unit', () => {
    expect(units("g.V().has('name', xx1)")).toEqual(["S 'name'", 'V xx1']);
  });

  it('finds every string suffix form', () => {
    expect(units("g.inject('a's, ''s, \"\", 'b')")).toEqual(["S 'a's", "S ''s", 'S ""', "S 'b'"]);
  });

  it('has no unit for an empty query', () => {
    expect(units("''")).toEqual([]);
  });

  it('has no unit for a map key that holds a string literal', () => {
    expect(units("g.mergeV([['a','b']:1])")).toEqual(["S 'a'", "S 'b'"]);
  });
});

describe('marking', () => {
  it('reports a collection map key once however many units it holds', () => {
    const query = parsed("g.mergeV([['a','b']:1])");
    const marks = new UnitMarks(query);
    marks.mark(find(query.tree, 'MapKeyContext'), UnitClass.UNVERIFIED, {
      what: 'map key',
      reason: 'key is not a string literal',
    });
    expect(marks.unverified).toEqual([
      { what: 'map key', reason: 'key is not a string literal', line: 1, column: 11 },
    ]);
    for (const unit of marks.units) {
      expect(marks.classOf(unit.token.tokenIndex)).toBe(UnitClass.UNVERIFIED);
      expect(marks.markCount(unit.token.tokenIndex)).toBe(1);
    }
    expect(completenessPass(query, marks)).toEqual([]);
  });

  it('emits a reference per string unit with a decoded name and a 1-based position', () => {
    const query = parsed('g.V().hasLabel(\'person\', "o\'\\"x")');
    const marks = new UnitMarks(query);
    marks.mark(
      find(query.tree, 'TraversalMethod_hasLabel_String_StringContext'),
      UnitClass.LOOK_UP,
      vertexLabel
    );
    expect(marks.references).toEqual([
      {
        token: marks.units[0]!.token.tokenIndex,
        cls: 'look_up',
        as: 'label',
        kind: 'vertex',
        rule: 'schema',
        step: 'hasLabel',
        name: 'person',
        line: 1,
        column: 16,
      },
      expect.objectContaining({ name: 'o\'"x', column: 26 }),
    ]);
    expect(marks.unverified).toEqual([]);
  });

  it('names a naked map key by its text', () => {
    const query = parsed("g.addV('x').property([name:'y'])");
    const marks = new UnitMarks(query);
    marks.mark(find(query.tree, 'MapKeyContext'), UnitClass.NEW_NAME, {
      as: 'property_key',
      kind: 'vertex',
      rule: 'schema',
      step: 'property',
    });
    expect(marks.references).toEqual([
      expect.objectContaining({ cls: 'new_name', name: 'name', line: 1, column: 23 }),
    ]);
  });

  it('does not mark units under a nested traversal', () => {
    const query = parsed("g.V().where(__.has('age')).has('name')");
    const marks = new UnitMarks(query);
    for (const step of findAll(query.tree, 'TraversalMethod_whereContext')) {
      marks.mark(step, UnitClass.VALUE);
    }
    const has = findAll(query.tree, 'TraversalMethod_has_StringContext');
    marks.mark(has[1]!, UnitClass.LOOK_UP);
    expect(marks.units.map(unit => marks.markCount(unit.token.tokenIndex))).toEqual([0, 1]);
    expect(completenessPass(query, marks)).toEqual([
      {
        what: 'argument of has()',
        reason: 'not recognised by the validator',
        line: 1,
        column: 20,
      },
    ]);
  });

  it('keeps one class and one reference when a unit is marked twice with the same class', () => {
    const query = parsed("g.V().hasLabel('person')");
    const marks = new UnitMarks(query);
    const step = find(query.tree, 'TraversalMethod_hasLabel_String_StringContext');
    marks.mark(step, UnitClass.LOOK_UP, vertexLabel);
    marks.mark(step, UnitClass.LOOK_UP, vertexLabel);
    const token = marks.units[0]!.token.tokenIndex;
    expect(marks.classOf(token)).toBe(UnitClass.LOOK_UP);
    expect(marks.markCount(token)).toBe(2);
    expect(marks.references).toHaveLength(1);
    expect(marks.unverified).toEqual([]);
  });

  it('makes a unit marked with two classes unverified and drops its reference', () => {
    const query = parsed("g.V().hasLabel('person')");
    const marks = new UnitMarks(query);
    const step = find(query.tree, 'TraversalMethod_hasLabel_String_StringContext');
    marks.mark(step, UnitClass.LOOK_UP, vertexLabel);
    marks.mark(step, UnitClass.VALUE);
    marks.mark(step, UnitClass.DECLARED);
    const token = marks.units[0]!.token.tokenIndex;
    expect(marks.classOf(token)).toBe(UnitClass.UNVERIFIED);
    expect(marks.markCount(token)).toBe(3);
    expect(marks.references).toEqual([]);
    expect(marks.unverified).toEqual([
      {
        what: 'argument of hasLabel()',
        reason: 'classified twice by the validator',
        line: 1,
        column: 16,
      },
    ]);
    expect(completenessPass(query, marks)).toEqual([]);
  });
});

describe('completeness pass', () => {
  it('reports every unmarked unit with its step', () => {
    const query = parsed("g.V().out('knows').has('age', xx1).values('name')");
    expect(completenessPass(query, new UnitMarks(query))).toEqual([
      { what: 'argument of out()', reason: 'not recognised by the validator', line: 1, column: 11 },
      { what: 'argument of has()', reason: 'not recognised by the validator', line: 1, column: 24 },
      { what: 'argument of has()', reason: 'not recognised by the validator', line: 1, column: 31 },
      {
        what: 'argument of values()',
        reason: 'not recognised by the validator',
        line: 1,
        column: 43,
      },
    ]);
  });

  it('names spawn and source steps as the grammar does', () => {
    const query = parsed("g.withSideEffect('a', 1).inject('x').asNumber()");
    const [sideEffect, inject] = collectUnits(query);
    expect(enclosingStep(sideEffect!.node)).toBe('withSideEffect');
    expect(enclosingStep(inject!.node)).toBe('inject');
  });

  it('reports nothing once every unit is marked', () => {
    const query = parsed("g.V().has('name', 'marko')");
    const marks = new UnitMarks(query);
    marks.mark(query.tree, UnitClass.VALUE);
    expect(completenessPass(query, marks)).toEqual([]);
  });
});
