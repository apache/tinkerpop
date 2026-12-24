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

/** References as `<cls> <as> <kind> <name> @<column>`. */
function refs(query: string): string[] {
  return walk(query).references.map(
    ref => `${ref.cls} ${ref.as} ${ref.kind} ${ref.name} @${ref.column}`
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
      'look_up property_key vertex a @11',
      'look_up property_key edge b @27',
      'look_up property_key vertex c @42',
    ]);
  });

  it('becomes unknown after any other step', () => {
    expect(refs("g.V().local(__.out()).has('x')")).toEqual(['look_up property_key unknown x @27']);
  });

  it('starts a nested traversal with the input kind of its step', () => {
    expect(refs("g.E().where(__.has('weight'))")).toEqual(['look_up property_key edge weight @20']);
  });

  it('is kept by repeat when the body keeps it', () => {
    expect(refs("g.V().repeat(__.out()).has('name')")).toEqual([
      'look_up property_key vertex name @28',
    ]);
    expect(refs("g.V().repeat(__.outE()).has('name')")).toEqual([
      'look_up property_key unknown name @29',
    ]);
  });

  it('takes the kind of select(a) from its as(a) steps', () => {
    expect(refs("g.V().as('a').out().select('a').values('name')")).toEqual([
      'look_up property_key vertex name @40',
    ]);
    expect(refs("g.E(1).as('e').select(Pop.last, 'e').values('weight')")).toEqual([
      'look_up property_key edge weight @45',
    ]);
  });

  it('is unknown after select(a) when a is declared with two kinds', () => {
    expect(refs("g.V().as('a').outE().as('a').select('a').values('weight')")).toEqual([
      'look_up property_key unknown weight @49',
    ]);
    expect(
      refs("g.V().union(__.out().as('a'), __.outE().as('a')).select('a').values('name')")
    ).toEqual(['look_up property_key unknown name @69']);
  });

  it('is unknown after select(a) when a is declared by a step other than as', () => {
    expect(refs("g.V().aggregate('a').as('a').select('a').values('name')")).toEqual([
      'look_up property_key unknown name @49',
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
      'look_up label edge a @11',
      'look_up label edge b @19',
      'look_up label edge c @29',
      'look_up label edge d @39',
      'look_up label edge e @54',
      'look_up label edge f @72',
      'look_up label edge g @105',
      'look_up label edge h @133',
    ]);
  });

  it('reads labels of the current kind in hasLabel and has(label | T.label, v)', () => {
    expect(refs("g.E().hasLabel('knows')")).toEqual(['look_up label edge knows @16']);
    expect(refs("g.V().has(label, 'person')")).toEqual(['look_up label vertex person @18']);
  });

  it('checks eq, neq, within and without literals of a label predicate', () => {
    expect(refs("g.V().hasLabel(eq('a').or(without('b', 'c'))).has(T.label, within('d'))")).toEqual(
      [
        'look_up label vertex a @19',
        'look_up label vertex b @35',
        'look_up label vertex c @40',
        'look_up label vertex d @67',
      ]
    );
  });

  it('reports other predicates over labels as unverified', () => {
    expect(entries("g.V().hasLabel(startingWith('a'))")).toEqual([
      'argument of hasLabel() | predicate cannot be matched against the schema statically @16',
    ]);
  });

  it('does not check a label computed by a traversal', () => {
    expect(walk("g.V().has(T.label, __.constant('x'))").unverified).toEqual([]);
    expect(walk('g.V().hasLabel(__.label())').unverified).toEqual([]);
  });

  it('reads property keys of the parent kind in hasLabel after properties()', () => {
    expect(refs("g.E().properties('weight').hasLabel('x')")).toEqual([
      'look_up property_key edge weight @18',
      'look_up property_key edge x @37',
    ]);
  });

  it('writes labels in addLabel and reads them in dropLabel', () => {
    expect(refs("g.addV('x').addLabel('employee')")).toEqual([
      'new_name label vertex x @8',
      'new_name label vertex employee @22',
    ]);
    expect(refs("g.V().dropLabel('knows')")).toEqual(['look_up label vertex knows @17']);
  });

  it('does not check labels added or dropped by a traversal', () => {
    expect(walk("g.V().addLabel(__.constant('a'))").unverified).toEqual([]);
    expect(walk("g.V().dropLabel(__.constant('a'))").unverified).toEqual([]);
  });

  it('reads keys of the current kind in has and hasNot, with values in v and P', () => {
    expect(
      refs("g.V().has('a').has('b', 1).has('c', gt(2)).has('d', __.values('e')).hasNot('f')")
    ).toEqual([
      'look_up property_key vertex a @11',
      'look_up property_key vertex b @20',
      'look_up property_key vertex c @32',
      'look_up property_key vertex d @48',
      'look_up property_key vertex e @63',
      'look_up property_key vertex f @76',
    ]);
  });

  it('reads the label and the key of has(l, k, v)', () => {
    expect(refs("g.V().has('person', 'age', __.constant(1))")).toEqual([
      'look_up label vertex person @11',
      'look_up property_key vertex age @21',
    ]);
    expect(refs("g.V().has('person','name',startingWith('m'))")).toEqual([
      'look_up label vertex person @11',
      'look_up property_key vertex name @20',
    ]);
  });

  it('reads key() tests as keys of the parent kind after properties()', () => {
    expect(refs("g.V().properties().hasKey('nmae')")).toEqual([
      'look_up property_key vertex nmae @27',
    ]);
    expect(refs("g.V().properties().hasKey(within('a')).has(T.key, 'b')")).toEqual([
      'look_up property_key vertex a @34',
      'look_up property_key vertex b @51',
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

  it('does not check a key computed by a traversal', () => {
    expect(walk("g.V().hasKey(__.constant('a'))").unverified).toEqual([]);
    expect(walk("g.V().has(key, __.constant('a'))").unverified).toEqual([]);
  });

  it('treats ids and T.value arguments as values', () => {
    const result = walk(
      "g.V(1, 'a').hasId('b').has(T.id, 4).has(T.value, 'c').hasValue('d').E('e')"
    );
    expect(result.references).toEqual([]);
    expect(result.unverified).toEqual([]);
  });

  it('reads labels in label().is(v | P)', () => {
    expect(refs("g.V().label().is(eq('person'))")).toEqual(['look_up label vertex person @21']);
    expect(refs("g.E().label().is('knows')")).toEqual(['look_up label edge knows @18']);
  });

  it('reads option strings of choose(label()) as labels of the kind before choose', () => {
    expect(refs("g.V().choose(label()).option('person', __.out()).option(1, __.in())")).toEqual([
      'look_up label vertex person @30',
    ]);
    expect(refs("g.V().choose(T.label).option('person', __.has('name'))")).toEqual([
      'look_up label vertex person @30',
      'look_up property_key vertex name @47',
    ]);
  });

  it('reads option strings of another choose as values', () => {
    expect(refs("g.V().choose(__.values('a')).option('person', __.out())")).toEqual([
      'look_up property_key vertex a @24',
    ]);
  });

  it('reads keys of the current kind in values, properties, valueMap, elementMap and propertyMap', () => {
    expect(refs("g.V().values('a')")).toEqual(['look_up property_key vertex a @14']);
    expect(refs("g.E().properties('a')")).toEqual(['look_up property_key edge a @18']);
    expect(refs("g.V().valueMap(true, 'a')")).toEqual(['look_up property_key vertex a @22']);
    expect(refs("g.V().elementMap('a')")).toEqual(['look_up property_key vertex a @18']);
    expect(refs("g.V().propertyMap('a')")).toEqual(['look_up property_key vertex a @19']);
  });

  it('writes labels in addV and addE', () => {
    expect(refs("g.addV('a').addE('b').V().addV('c')")).toEqual([
      'new_name label vertex a @8',
      'new_name label edge b @18',
      'new_name label vertex c @32',
    ]);
    expect(refs("g.addE('d')")).toEqual(['new_name label edge d @8']);
  });

  it('writes the key of property(k, v) and property(cardinality, k, v)', () => {
    expect(refs("g.V().property('a', 1).property(list, 'b', 2)")).toEqual([
      'new_name property_key vertex a @16',
      'new_name property_key vertex b @39',
    ]);
  });

  it('gives T.id no unit in property()', () => {
    const result = walk("g.addV('x').property(T.id, 1)");
    expect(result.unverified).toEqual([]);
    expect(refs("g.addV('x').property(T.id, 1)")).toEqual(['new_name label vertex x @8']);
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

  it('does not check the varargs keys of property(), which are meta-property keys', () => {
    const result = walk("g.V().property('name', 'x', 'since', 2010)");
    expect(result.unverified).toEqual([]);
    expect(refs("g.V().property('name', 'x', 'since', 2010)")).toEqual([
      'new_name property_key vertex name @16',
    ]);
  });

  it('reads map keys of property(map) as new names and of mergeV and mergeE as look-ups', () => {
    expect(refs("g.V().property([name:'y', ('age'):1]).property(single, [x:1])")).toEqual([
      'new_name property_key vertex name @17',
      'new_name property_key vertex age @28',
      'new_name property_key vertex x @57',
    ]);
    expect(refs("g.V().mergeV([name:'a']).mergeE([weight:1])")).toEqual([
      'look_up property_key vertex name @15',
      'look_up property_key edge weight @34',
    ]);
  });

  it('writes keys of option(onCreate | onMatch) maps and reads vertex keys of option(outV | inV)', () => {
    expect(
      refs(
        "g.mergeE([(T.label):'knows', (Direction.OUT):1, weight:0.5])" +
          ".option(Merge.onCreate, [since:1]).option(Merge.outV, [name:'a'])"
      )
    ).toEqual([
      'look_up label edge knows @21',
      'look_up property_key edge weight @49',
      'new_name property_key edge since @86',
      'look_up property_key vertex name @116',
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

  it('does not check meta-property keys after properties()', () => {
    const result = walk("g.V().properties().has('a').hasNot('b').values('c').properties('d')");
    expect(result.unverified).toEqual([]);
    // values() ends the property kind, so 'd' is a plain key of unknown kind
    expect(result.references.map(ref => `${ref.kind} ${ref.name}`)).toEqual(['unknown d']);
    for (const query of [
      "g.V().properties().property('since', 1)",
      "g.V().properties('name').valueMap('a', 'b')",
      "g.E().properties().has('x')",
    ]) {
      expect(walk(query).unverified).toEqual([]);
      expect(walk(query).references.filter(ref => ref.step !== 'properties')).toEqual([]);
    }
  });
});

describe('the by() rule', () => {
  it('reads by(k) as a key of the input kind of order, group, groupCount, project, sample and dedup()', () => {
    expect(refs("g.V().order().by('a').group().by('b').by(__.values('c'))")).toEqual([
      'look_up property_key vertex a @18',
      'look_up property_key vertex b @34',
      'look_up property_key vertex c @52',
    ]);
    expect(refs("g.E().groupCount().by('a')")).toEqual(['look_up property_key edge a @23']);
    expect(refs("g.V().project('p').by('a', desc)")).toEqual(['look_up property_key vertex a @23']);
    expect(refs("g.V().sample(2).by('a')")).toEqual(['look_up property_key vertex a @20']);
    expect(refs("g.V().dedup().by('a')")).toEqual(['look_up property_key vertex a @18']);
  });

  it('does not check by(k) after properties(), which is a meta-property key', () => {
    const query = "g.V().properties('name').order().by('since')";
    expect(walk(query).unverified).toEqual([]);
    expect(refs(query)).toEqual(['look_up property_key vertex name @18']);
  });

  it('does not check by(k) of other steps, which may name a map key', () => {
    for (const query of [
      "g.V().path().by('name').by(T.label)",
      "g.V().as('a').out().as('b').select('a','b').by('name')",
      "g.V().outE().as('e').inV().dedup('e').by('weight')",
    ]) {
      expect(walk(query).references).toEqual([]);
      expect(walk(query).unverified).toEqual([]);
    }
    expect(refs("g.V().values('age').math('_ + 1').by('age')")).toEqual([
      'look_up property_key vertex age @14',
    ]);
  });

  it('does not check by(k) when the input kind is unknown', () => {
    expect(walk("g.V().local(__.out()).order().by('a')").references).toEqual([]);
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

  it('does not check undeclared select, where, cap and dedup keys, which may name map keys', () => {
    for (const query of [
      "g.V().valueMap().select('nmae')",
      "g.V().elementMap().select('name','agee')",
      "g.V().where('a', eq('b')).cap('c').dedup(local, 'd')",
    ]) {
      expect(walk(query).references).toEqual([]);
      expect(walk(query).unverified).toEqual([]);
    }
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
  });

  it('marks the service name and parameters of call, and the file of io, as values', () => {
    expect(walk("g.call('svc', [a:'b']).call('x', [c:1], __.out())").references).toEqual([]);
    expect(walk("g.io('file.json').with('reader', 'graphson').read()").references).toEqual([]);
  });

  it('marks strategy configuration values as values and walks traversals in them', () => {
    expect(
      refs("g.withStrategies(SubgraphStrategy(vertices: __.has('name', 'x'), x: 'y')).V()")
    ).toEqual(['look_up property_key unknown name @52']);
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
    expect(refs("g.V().has('name', xx1)")).toEqual(['look_up property_key vertex name @11']);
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

  it('does not check the %{k} names of format(), which may name map keys', () => {
    expect(walk("g.V().format('%{name} is %{age}')").references).toEqual([]);
    expect(walk("g.V().format('%{name} is %{age}')").unverified).toEqual([]);
    expect(walk("g.V().format('plain')").references).toEqual([]);
  });

  it('does not report values', () => {
    const result = walk(
      "g.V().has('name', 'x').has('age', within(1, 2)).values('age').is(gt(3)).property('a', 4)"
    );
    expect(result.unverified).toEqual([]);
    expect(result).not.toHaveProperty('valueCount');
  });
});
