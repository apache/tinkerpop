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
 * @fileoverview Tests for the validator's walk: which tokens name labels and property keys, of which
 * element kind, and what is reported as unverified.
 */

import { describe, it, expect } from '@jest/globals';
import { parseQuery } from '../src/validation/parse.js';
import {
  walkQuery,
  walkWithMarks,
  type WalkOptions,
  type WalkResult,
} from '../src/validation/walk.js';

const RUN_REGISTERED: WalkOptions = { registeredTools: new Set(['run_gremlin_query']) };

/** Walks a query and checks that every unit was marked exactly once. */
function walk(query: string, options: WalkOptions = {}): WalkResult {
  const parsed = parseQuery(query);
  expect(parsed.errors).toEqual([]);
  const { result, marks } = walkWithMarks(parsed, options);
  for (const unit of marks.units) {
    expect([unit.token.text, marks.markCount(unit.token.tokenIndex)]).toEqual([unit.token.text, 1]);
  }
  for (const entry of result.unverified) {
    expect(entry.reason).not.toBe('not recognised by the validator');
    expect(entry.reason).not.toBe('classified twice by the validator');
  }
  return result;
}

/** References as `<cls> <as> <kind> <rule> <name> @<column>[ labels=<l1>,<l2>]`. */
function refs(query: string): string[] {
  return walk(query).references.map(
    ref =>
      `${ref.cls} ${ref.as} ${ref.kind} ${ref.rule} ${ref.name} @${ref.column}` +
      (ref.labels ? ` labels=${ref.labels.join(',')}` : '')
  );
}

/** Unverified entries as `<what> | <reason> @<column>`. */
function entries(query: string, options: WalkOptions = {}): string[] {
  return walk(query, options).unverified.map(
    entry => `${entry.what} | ${entry.reason} @${entry.column}`
  );
}

describe('walk results', () => {
  it('gives a reference with every field', () => {
    expect(walk("g.V().hasLabel('person').has('name', 'x')").references).toEqual([
      {
        token: expect.any(Number),
        cls: 'look_up',
        as: 'label',
        kind: 'vertex',
        rule: 'schema',
        name: 'person',
        line: 1,
        column: 16,
        step: 'hasLabel',
      },
      {
        token: expect.any(Number),
        cls: 'look_up',
        as: 'property_key',
        kind: 'vertex',
        rule: 'schema',
        labels: ['person'],
        name: 'name',
        line: 1,
        column: 30,
        step: 'has',
      },
    ]);
  });

  it('needs a query without syntax errors', () => {
    expect(() => walkQuery(parseQuery('g.V(('))).toThrow();
  });
});

describe('traversal count', () => {
  it('counts one traversal', () => {
    const result = walk('g.V().out().count()');
    expect(result.traversals).toBe(1);
    expect(result.note).toBeUndefined();
  });

  it('counts each top-level query and notes more than one', () => {
    const result = walk('g.V().count(); g.E().count()');
    expect(result.traversals).toBe(2);
    expect(result.note).toBe('2 traversals found; most callers expect one');
  });

  it('follows toString() inward', () => {
    expect(walk('g.V().count().toString()').traversals).toBe(1);
  });

  it('counts no traversal for a bare source or an empty query', () => {
    expect(walk('g').traversals).toBe(0);
    expect(walk('g.withBulk(false)').traversals).toBe(0);
    expect(walk("''").traversals).toBe(0);
  });

  it.each(['g.tx().begin()', 'g.tx().commit()', 'g.tx().rollback()'])(
    'counts %s as one traversal',
    query => {
      expect(walk(query).traversals).toBe(1);
    }
  );

  it('does not count nested terminated traversals', () => {
    expect(walk("g.V().has('name', g.V(1).values('name').next()).count()").traversals).toBe(1);
  });
});

describe('element kind', () => {
  it('is vertex after V and out, edge after outE, and kept by filters', () => {
    expect(refs("g.V().has('a').outE().has('b').inV().has('c')")).toEqual([
      'look_up property_key vertex schema a @11',
      'look_up property_key edge schema b @27',
      'look_up property_key vertex schema c @42',
    ]);
  });

  it('becomes unknown after any other step', () => {
    expect(refs("g.V().local(__.out()).has('x')")).toEqual([
      'look_up property_key unknown schema x @27',
    ]);
  });

  it('starts a nested traversal with the input kind of its step', () => {
    expect(refs("g.E().where(__.has('weight'))")).toEqual([
      'look_up property_key edge schema weight @20',
    ]);
  });

  it('is kept by repeat when the body keeps it', () => {
    expect(refs("g.V().repeat(__.out()).has('name')")).toEqual([
      'look_up property_key vertex schema name @28',
    ]);
    expect(refs("g.V().repeat(__.outE()).has('name')")).toEqual([
      'look_up property_key unknown schema name @29',
    ]);
  });

  it('takes the kind of select(a) from its as(a) steps', () => {
    expect(refs("g.V().as('a').out().select('a').values('name')")).toEqual([
      'look_up property_key vertex schema name @40',
    ]);
    expect(refs("g.E(1).as('e').select(Pop.last, 'e').values('weight')")).toEqual([
      'look_up property_key edge schema weight @45',
    ]);
  });

  it('is unknown after select(a) when a is declared with two kinds', () => {
    expect(refs("g.V().as('a').outE().as('a').select('a').values('weight')")).toEqual([
      'look_up property_key unknown schema weight @49',
    ]);
    expect(
      refs("g.V().union(__.out().as('a'), __.outE().as('a')).select('a').values('name')")
    ).toEqual(['look_up property_key unknown schema name @69']);
  });

  it('is unknown after select(a) when a is declared by a step other than as', () => {
    expect(refs("g.V().aggregate('a').as('a').select('a').values('name')")).toEqual([
      'look_up property_key unknown schema name @49',
    ]);
  });
});

describe('labels fixed in a chain', () => {
  it('records labels fixed by hasLabel, kept by filters', () => {
    expect(refs("g.V().hasLabel(within('a','b')).where(__.has('x')).has('name')")).toEqual([
      'look_up label vertex schema a @23',
      'look_up label vertex schema b @27',
      'look_up property_key vertex schema x @46 labels=a,b',
      'look_up property_key vertex schema name @56 labels=a,b',
    ]);
  });

  it('records labels fixed by has(l, k, v), addV, addE and a T.label map entry', () => {
    expect(refs("g.V().has('person', 'name', 'x').values('age')")).toEqual([
      'look_up label vertex schema person @11',
      'look_up property_key vertex schema name @21 labels=person',
      'look_up property_key vertex schema age @41 labels=person',
    ]);
    expect(refs("g.addV('person').property('name', 'x')")).toEqual([
      'new_name label vertex schema person @8',
      'new_name property_key vertex schema name @27 labels=person',
    ]);
    expect(refs("g.V().addE('knows').property('w', 1)")).toEqual([
      'new_name label edge schema knows @12',
      'new_name property_key edge schema w @30 labels=knows',
    ]);
    expect(refs("g.mergeV([(T.label):'person', name:'x'])")).toEqual([
      'look_up label vertex schema person @21',
      'look_up property_key vertex schema name @31 labels=person',
    ]);
  });

  it('drops labels at other steps and at addLabel', () => {
    expect(refs("g.V().hasLabel('person').out().has('name')")).toEqual([
      'look_up label vertex schema person @16',
      'look_up property_key vertex schema name @36',
    ]);
    expect(refs("g.V().hasLabel('person').addLabel('x').has('name')")).toEqual([
      'look_up label vertex schema person @16',
      'new_name label vertex schema x @35',
      'look_up property_key vertex schema name @44',
    ]);
  });

  it('fixes no labels from a predicate other than eq or within', () => {
    expect(refs("g.V().hasLabel(neq('a')).has('name')")).toEqual([
      'look_up label vertex schema a @20',
      'look_up property_key vertex schema name @30',
    ]);
  });
});

describe('schema-name positions', () => {
  it('reads edge labels in out, in, both, outE, inE, bothE, toE and to(Direction)', () => {
    expect(
      refs(
        "g.V().out('a').in('b').both('c').outE('d').inV().inE('e').outV().bothE('f').otherV()" +
          ".toE(Direction.OUT, 'g').inV().to(Direction.IN, 'h')"
      )
    ).toEqual([
      'look_up label edge schema a @11',
      'look_up label edge schema b @19',
      'look_up label edge schema c @29',
      'look_up label edge schema d @39',
      'look_up label edge schema e @54',
      'look_up label edge schema f @72',
      'look_up label edge schema g @105',
      'look_up label edge schema h @133',
    ]);
  });

  it('reads labels of the current kind in hasLabel and has(label | T.label, v)', () => {
    expect(refs("g.E().hasLabel('knows')")).toEqual(['look_up label edge schema knows @16']);
    expect(refs("g.V().has(label, 'person')")).toEqual(['look_up label vertex schema person @18']);
  });

  it('checks eq, neq, within and without literals of a label predicate', () => {
    expect(refs("g.V().hasLabel(eq('a').or(without('b', 'c'))).has(T.label, within('d'))")).toEqual(
      [
        'look_up label vertex schema a @19',
        'look_up label vertex schema b @35',
        'look_up label vertex schema c @40',
        'look_up label vertex schema d @67',
      ]
    );
  });

  it('reports other predicates over labels as unverified', () => {
    expect(entries("g.V().hasLabel(startingWith('a'))")).toEqual([
      'argument of hasLabel() | predicate cannot be matched against the schema statically @16',
    ]);
  });

  it('reports a label computed by a traversal', () => {
    expect(entries("g.V().has(T.label, __.constant('x'))")).toEqual([
      'label | computed by a traversal at run time @20',
    ]);
    expect(entries('g.V().hasLabel(__.label())')).toEqual([
      'label | computed by a traversal at run time @16',
    ]);
  });

  it('reads property keys of the parent kind in hasLabel after properties()', () => {
    expect(refs("g.E().properties('weight').hasLabel('x')")).toEqual([
      'look_up property_key edge schema weight @18',
      'look_up property_key edge schema x @37',
    ]);
  });

  it('writes labels in addLabel and reads them in dropLabel', () => {
    expect(refs("g.addV('x').addLabel('employee')")).toEqual([
      'new_name label vertex schema x @8',
      'new_name label vertex schema employee @22',
    ]);
    expect(refs("g.V().dropLabel('knows')")).toEqual(['look_up label vertex schema knows @17']);
  });

  it('reports labels added or dropped by a traversal', () => {
    expect(entries("g.V().addLabel(__.constant('a'))")).toEqual([
      'label | computed by a traversal at run time @16',
    ]);
    expect(entries("g.V().dropLabel(__.constant('a'))")).toEqual([
      'label | computed by a traversal at run time @17',
    ]);
  });

  it('reads keys of the current kind in has and hasNot, with values in v and P', () => {
    expect(
      refs("g.V().has('a').has('b', 1).has('c', gt(2)).has('d', __.values('e')).hasNot('f')")
    ).toEqual([
      'look_up property_key vertex schema a @11',
      'look_up property_key vertex schema b @20',
      'look_up property_key vertex schema c @32',
      'look_up property_key vertex schema d @48',
      'look_up property_key vertex schema e @63',
      'look_up property_key vertex schema f @76',
    ]);
  });

  it('reads a key of the label given in has(l, k, v)', () => {
    expect(refs("g.V().has('person', 'age', __.constant(1))")).toEqual([
      'look_up label vertex schema person @11',
      'look_up property_key vertex schema age @21 labels=person',
    ]);
    expect(refs("g.V().has('person','name',startingWith('m'))")).toEqual([
      'look_up label vertex schema person @11',
      'look_up property_key vertex schema name @20 labels=person',
    ]);
  });

  it('reads key() tests as keys of the parent kind after properties()', () => {
    expect(refs("g.V().properties().hasKey('nmae')")).toEqual([
      'look_up property_key vertex schema nmae @27',
    ]);
    expect(refs("g.V().properties().hasKey(within('a')).has(T.key, 'b')")).toEqual([
      'look_up property_key vertex schema a @34',
      'look_up property_key vertex schema b @51',
    ]);
  });

  it('reports a key() test on something that is not a property', () => {
    expect(entries("g.V().has(T.label, 'person').has(key, 'x')")).toEqual([
      'argument of has() | key() test on something that is not a property @39',
    ]);
    expect(entries("g.V().hasKey('x')")).toEqual([
      'argument of hasKey() | key() test on something that is not a property @14',
    ]);
  });

  it('reports a key computed by a traversal', () => {
    expect(entries("g.V().hasKey(__.constant('a'))")).toEqual([
      'property key | computed by a traversal at run time @14',
    ]);
    expect(entries("g.V().has(key, __.constant('a'))")).toEqual([
      'property key | computed by a traversal at run time @16',
    ]);
  });

  it('treats ids and T.value arguments as values', () => {
    const result = walk(
      "g.V(1, 'a').hasId('b').has(T.id, 4).has(T.value, 'c').hasValue('d').E('e')"
    );
    expect(result.references).toEqual([]);
    expect(result.unverified).toEqual([]);
    expect(result.valueCount).toBe(7);
    expect(result.firstValue).toEqual({ line: 1, column: 5 });
  });

  it('reads labels in label().is(v | P)', () => {
    expect(refs("g.V().label().is(eq('person'))")).toEqual([
      'look_up label vertex schema person @21',
    ]);
    expect(refs("g.E().label().is('knows')")).toEqual(['look_up label edge schema knows @18']);
  });

  it('reads option strings of choose(label()) as labels of the kind before choose', () => {
    expect(refs("g.V().choose(label()).option('person', __.out()).option(1, __.in())")).toEqual([
      'look_up label vertex schema person @30',
    ]);
    expect(refs("g.V().choose(T.label).option('person', __.has('name'))")).toEqual([
      'look_up label vertex schema person @30',
      'look_up property_key vertex schema name @47',
    ]);
  });

  it('reads option strings of another choose as values', () => {
    expect(refs("g.V().choose(__.values('a')).option('person', __.out())")).toEqual([
      'look_up property_key vertex schema a @24',
    ]);
  });

  it('reads keys of the current kind in values, properties, valueMap, elementMap and propertyMap', () => {
    expect(refs("g.V().values('a')")).toEqual(['look_up property_key vertex schema a @14']);
    expect(refs("g.E().properties('a')")).toEqual(['look_up property_key edge schema a @18']);
    expect(refs("g.V().valueMap(true, 'a')")).toEqual(['look_up property_key vertex schema a @22']);
    expect(refs("g.V().elementMap('a')")).toEqual(['look_up property_key vertex schema a @18']);
    expect(refs("g.V().propertyMap('a')")).toEqual(['look_up property_key vertex schema a @19']);
  });

  it('writes labels in addV and addE', () => {
    expect(refs("g.addV('a').addE('b').V().addV('c')")).toEqual([
      'new_name label vertex schema a @8',
      'new_name label edge schema b @18',
      'new_name label vertex schema c @32',
    ]);
    expect(refs("g.addE('d')")).toEqual(['new_name label edge schema d @8']);
  });

  it('writes the key of property(k, v) and property(cardinality, k, v)', () => {
    expect(refs("g.V().property('a', 1).property(list, 'b', 2)")).toEqual([
      'new_name property_key vertex schema a @16',
      'new_name property_key vertex schema b @39',
    ]);
  });

  it('gives T.id no unit in property() and counts its value', () => {
    const result = walk("g.addV('x').property(T.id, 1)");
    expect(result.unverified).toEqual([]);
    expect(result.valueCount).toBe(1);
  });

  it('reports a property key that is not a string literal', () => {
    expect(entries("g.addV().property(T.label, 'person').property(1, 2)")).toEqual([
      'argument of property() | key is not a string literal @19',
      'argument of property() | key is not a string literal @47',
    ]);
    expect(entries("g.addV().property(__.constant('a'), 'b')")).toEqual([
      'argument of property() | key is not a string literal @19',
    ]);
  });

  it('reports the varargs keys of property() as meta-property keys', () => {
    expect(walk("g.V().property('name', 'x', 'since', 2010)").unverified).toEqual([
      {
        what: "meta-property key 'since'",
        as: 'meta-property key',
        name: 'since',
        line: 1,
        column: 29,
        reason: 'the schema does not list meta-properties',
      },
    ]);
  });

  it('reads map keys of property(map) as new names and of mergeV and mergeE as look-ups', () => {
    expect(refs("g.V().property([name:'y', ('age'):1]).property(single, [x:1])")).toEqual([
      'new_name property_key vertex schema name @17',
      'new_name property_key vertex schema age @28',
      'new_name property_key vertex schema x @57',
    ]);
    expect(refs("g.V().mergeV([name:'a']).mergeE([weight:1])")).toEqual([
      'look_up property_key vertex schema name @15',
      'look_up property_key edge schema weight @34',
    ]);
  });

  it('writes keys of option(onCreate | onMatch) maps and reads vertex keys of option(outV | inV)', () => {
    expect(
      refs(
        "g.mergeE([(T.label):'knows', (Direction.OUT):1, weight:0.5])" +
          ".option(Merge.onCreate, [since:1]).option(Merge.outV, [name:'a'])"
      )
    ).toEqual([
      'look_up label edge schema knows @21',
      'look_up property_key edge schema weight @49 labels=knows',
      'new_name property_key edge schema since @86 labels=knows',
      'look_up property_key vertex schema name @116',
    ]);
  });

  it('declares the loop name of repeat and uses it in loops', () => {
    const result = walk("g.V().repeat('a', __.out()).until(__.loops('a').is(2))");
    expect(result.references).toEqual([]);
    expect(result.unverified).toEqual([]);
  });

  it('reports a loop name repeat does not declare', () => {
    expect(entries("g.V().loops('b')")).toEqual([
      'argument of loops() | loop name not declared in this query @13',
    ]);
    expect(entries("g.V().as('b').loops('b')")).toEqual([
      'argument of loops() | loop name not declared in this query @21',
    ]);
  });

  it('reports meta-property keys after properties()', () => {
    const result = walk("g.V().properties().has('a').hasNot('b').values('c').properties('d')");
    expect(result.unverified.map(entry => `${entry.name} @${entry.column}`)).toEqual([
      'a @24',
      'b @36',
      'c @48',
    ]);
    // values() ends the property kind, so 'd' is a plain key of unknown kind
    expect(result.references.map(ref => `${ref.kind} ${ref.name}`)).toEqual(['unknown d']);
    expect(entries("g.V().properties().property('since', 1)")).toEqual([
      "meta-property key 'since' | the schema does not list meta-properties @29",
    ]);
    expect(entries("g.V().properties('name').valueMap('a', 'b')")).toEqual([
      "meta-property key 'a' | the schema does not list meta-properties @35",
      "meta-property key 'b' | the schema does not list meta-properties @40",
    ]);
    expect(entries("g.E().properties().has('x')")).toEqual([
      "meta-property key 'x' | edge properties have no meta-properties; the schema cannot check it @24",
    ]);
  });
});

describe('the by() rule', () => {
  it('reads by(k) as a key of the input kind of order, group, groupCount, project, sample and dedup()', () => {
    expect(refs("g.V().order().by('a').group().by('b').by(__.values('c'))")).toEqual([
      'look_up property_key vertex schema a @18',
      'look_up property_key vertex schema b @34',
      'look_up property_key vertex schema c @52',
    ]);
    expect(refs("g.E().groupCount().by('a')")).toEqual(['look_up property_key edge schema a @23']);
    expect(refs("g.V().project('p').by('a', desc)")).toEqual([
      'look_up property_key vertex schema a @23',
    ]);
    expect(refs("g.V().sample(2).by('a')")).toEqual(['look_up property_key vertex schema a @20']);
    expect(refs("g.V().dedup().by('a')")).toEqual(['look_up property_key vertex schema a @18']);
  });

  it('reads by(k) after properties() as a meta-property key', () => {
    expect(entries("g.V().properties('name').order().by('since')")).toEqual([
      "meta-property key 'since' | the schema does not list meta-properties @37",
    ]);
  });

  it('reads by(k) of other steps under the map-key rule', () => {
    expect(refs("g.V().path().by('name').by(T.label)")).toEqual([
      'look_up property_key unknown map_key name @17',
    ]);
    expect(refs("g.V().values('age').math('_ + 1').by('age')")).toEqual([
      'look_up property_key vertex schema age @14',
      'look_up property_key unknown map_key age @38',
    ]);
    expect(refs("g.V().as('a').out().as('b').select('a','b').by('name')")).toEqual([
      'look_up property_key unknown map_key name @48',
    ]);
    expect(refs("g.V().outE().as('e').inV().dedup('e').by('weight')")).toEqual([
      'look_up property_key unknown map_key weight @42',
    ]);
  });

  it('reads by(k) under the map-key rule when the input kind is unknown', () => {
    expect(refs("g.V().local(__.out()).order().by('a')")).toEqual([
      'look_up property_key unknown map_key a @34',
    ]);
  });
});

describe('map keys', () => {
  it('classifies each map key form', () => {
    const result = walk("g.mergeV([(T.label):'person', label:'x', (label):'y', 1:'z'])");
    expect(result.references.map(ref => `${ref.as} ${ref.name} @${ref.column}`)).toEqual([
      'label person @21',
      'property_key label @31',
      'label y @50',
    ]);
    expect(result.unverified).toEqual([
      { what: 'argument of mergeV()', reason: 'key is not a string literal', line: 1, column: 55 },
    ]);
  });

  it('reports a collection key once however many strings it holds', () => {
    expect(entries("g.mergeV([['a','b']:1])")).toEqual([
      'argument of mergeV() | key is not a string literal @11',
    ]);
  });

  it('treats T.id and Direction keys and their values as values', () => {
    const result = walk("g.mergeE([(T.id):'a', (Direction.OUT):'b', (Direction.IN):'c'])");
    expect(result.references).toEqual([]);
    expect(result.unverified).toEqual([]);
    expect(result.valueCount).toBe(3);
  });

  it('reports T.key and T.value keys', () => {
    expect(entries('g.mergeV([(T.key):1, (T.value):2])')).toEqual([
      'argument of mergeV() | key is not a string literal @11',
      'argument of mergeV() | key is not a string literal @22',
    ]);
  });
});

describe('declared names', () => {
  it('marks declarations and their uses as declared', () => {
    const result = walk(
      "g.withSideEffect('s', [1]).V().as('a').aggregate('g').group('h').groupCount('i')" +
        ".tree('t').subgraph('u').project('p').select('a').select('s').cap('g', 'h')" +
        ".where('a', eq('p')).where(neq('i')).dedup('t').select(last, 'u')"
    );
    expect(result.references).toEqual([]);
    expect(result.unverified).toEqual([]);
  });

  it('reads undeclared select, where, cap and dedup keys under the map-key rule', () => {
    expect(refs("g.V().valueMap().select('nmae')")).toEqual([
      'look_up property_key unknown map_key nmae @25',
    ]);
    expect(refs("g.V().elementMap().select('name','agee')")).toEqual([
      'look_up property_key unknown map_key name @27',
      'look_up property_key unknown map_key agee @34',
    ]);
    expect(refs("g.V().where('a', eq('b')).cap('c').dedup(local, 'd')")).toEqual([
      'look_up property_key unknown map_key a @13',
      'look_up property_key unknown map_key b @21',
      'look_up property_key unknown map_key c @31',
      'look_up property_key unknown map_key d @49',
    ]);
  });

  it('reads from and to step labels', () => {
    expect(walk("g.V().as('a').out().addE('knows').from('a')").unverified).toEqual([]);
    expect(entries("g.V().addE('knows').from('a').to('b')")).toEqual([
      'argument of from() | step label not declared in this query @26',
      'argument of to() | step label not declared in this query @34',
    ]);
  });
});

describe('values, variables, null and strings inside strings', () => {
  it('marks the arguments of value steps as values', () => {
    const result = walk(
      "g.withSack(1).with('k', 'v').V().constant('x').inject('y').fail('m').profile('p')" +
        ".split('a').replace('a', 'b').concat('x').conjoin('-').asDate().math('_ + 1')" +
        ".fold(0, sum).combine(['a']).difference(['a']).disjunct(['a']).intersect(['a'])" +
        ".merge(['a']).product(['a']).dateDiff(datetime('2020-01-01')).with('k', 'v')" +
        ".filter(eq('a')).emit(eq('b')).until(eq('c')).all(eq('d')).any(eq('e')).none(eq('f'))" +
        ".choose(eq('a'), __.out()).option(eq('b'), __.in()).option('c', __.in())" +
        ".coin(0.5).timeLimit(1).limit(xx1).is('q')"
    );
    expect(result.references).toEqual([]);
    expect(result.unverified).toEqual([]);
    expect(result.valueCount).toBe(0);
  });

  it('marks the service name and parameters of call, and the file of io, as values', () => {
    expect(walk("g.call('svc', [a:'b']).call('x', [c:1], __.out())").references).toEqual([]);
    expect(walk("g.io('file.json').with('reader', 'graphson').read()").references).toEqual([]);
  });

  it('marks strategy configuration values as values and walks traversals in them', () => {
    expect(
      refs("g.withStrategies(SubgraphStrategy(vertices: __.has('name', 'x'), x: 'y')).V()")
    ).toEqual(['look_up property_key unknown schema name @52']);
  });

  it('reports a variable in a schema-name position, naming run_gremlin_query only when registered', () => {
    expect(entries('g.V().hasLabel(xx1)', RUN_REGISTERED)).toEqual([
      "argument of hasLabel() | variable 'xx1': not checked; run_gremlin_query passes no parameters, so bind it or replace it with a literal before running @16",
    ]);
    expect(entries('g.V().out(xx1)')).toEqual([
      "argument of out() | variable 'xx1': not checked @11",
    ]);
  });

  it('marks a variable in a value position as a value', () => {
    const result = walk("g.V().has('name', xx1)");
    expect(result.unverified).toEqual([]);
    expect(result.valueCount).toBe(1);
  });

  it('reports null in a schema-name position', () => {
    expect(entries("g.V().out('knows', null).hasLabel(null)")).toEqual([
      'argument of out() | null in place of a name; the schema has no null names @20',
      'argument of hasLabel() | null in place of a name; the schema has no null names @35',
    ]);
  });

  it('reports the query string of match()', () => {
    expect(entries("g.match('MATCH (n) RETURN n')")).toEqual([
      'the query string of match() | its contents are another query language and are not parsed @9',
    ]);
    const result = walk("g.match('MATCH (n {name: $n}) RETURN n', [n: 'x'])");
    expect(result.references).toEqual([]);
    expect(result.unverified).toHaveLength(1);
  });

  it('reads each %{k} of format() under the map-key rule, positioned inside the string', () => {
    expect(refs("g.V().format('%{name} is %{age}')")).toEqual([
      'look_up property_key unknown map_key name @17',
      'look_up property_key unknown map_key age @28',
    ]);
    expect(walk("g.V().format('plain')").references).toEqual([]);
  });

  it('counts values in property positions and gives the first one', () => {
    const result = walk(
      "g.V().has('name', 'x').has('age', within(1, 2)).values('age').is(gt(3)).property('a', 4)"
    );
    expect(result.valueCount).toBe(5);
    expect(result.firstValue).toEqual({ line: 1, column: 19 });
  });

  it('does not count values outside property positions', () => {
    const result = walk("g.V().id().is(1).constant('x')");
    expect(result.valueCount).toBe(0);
    expect(result.firstValue).toBeUndefined();
  });
});
