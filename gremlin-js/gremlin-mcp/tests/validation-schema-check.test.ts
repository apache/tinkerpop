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
 * @fileoverview Tests for the validator's schema check: which references are found, which are
 * problems the schema proves, and which are reported as unverified.
 */

import { describe, it, expect } from '@jest/globals';
import { parseGremlin } from 'gremlin/language';
import { parseQuery } from '../src/validation/parse.js';
import { walkQuery, type WalkResult } from '../src/validation/walk.js';
import {
  checkReferences,
  gremlinString,
  valueTypesEntry,
  type SchemaCheckResult,
} from '../src/validation/schema-check.js';
import type { NameReference } from '../src/validation/units.js';
import type { GraphSchema } from '../src/gremlin/types.js';
import {
  EMPTY,
  MANY_LABELS,
  MODERN,
  MODERN_PERSON_OVER_LIMIT,
  MODERN_WITH_COUNTS,
  ORG_CHART,
  ORG_CHART_WITH_COUNTS,
} from './schema-fixtures.js';
import { featureTraversals } from './repo-files.js';

function walk(query: string): WalkResult {
  const parsed = parseQuery(query);
  expect(parsed.errors).toEqual([]);
  return walkQuery(parsed);
}

function check(query: string, schema: GraphSchema): SchemaCheckResult {
  return checkReferences(walk(query).references, schema);
}

/** Problems as `<problem> <as> <name>: <message>`. */
function problems(query: string, schema: GraphSchema): string[] {
  return check(query, schema).problems.map(p => `${p.problem} ${p.as} ${p.name}: ${p.message}`);
}

/** Unverified entries as `<what> | <reason>`. */
function entries(query: string, schema: GraphSchema): string[] {
  return check(query, schema).unverified.map(e => `${e.what} | ${e.reason}`);
}

const ELEMENT_KIND =
  'element kind | some names were checked against both vertex and edge labels because the element kind could not be determined';

/** A select of a step label declared on both a vertex and an edge has kind unknown. */
const UNKNOWN_KIND = "g.V().as('a').outE().as('a').select('a')";

const reference = (overrides: Partial<NameReference>): NameReference => ({
  token: 0,
  cls: 'look_up',
  as: 'property_key',
  kind: 'vertex',
  rule: 'schema',
  name: 'name',
  line: 1,
  column: 1,
  step: 'values',
  ...overrides,
});

describe('outcome rows', () => {
  it('row 1: a key of kind property is a meta-property entry', () => {
    const result = checkReferences([reference({ kind: 'property', name: 'since' })], MODERN);
    expect(result).toEqual({
      problems: [],
      unverified: [
        {
          what: "meta-property key 'since'",
          as: 'meta-property key',
          name: 'since',
          line: 1,
          column: 1,
          reason: 'the schema does not list meta-properties',
        },
      ],
      new_names: [],
    });
  });

  it.each([MODERN, MODERN_WITH_COUNTS])('row 2: a label of its kind is found', schema => {
    expect(check("g.V().hasLabel('person').outE('knows')", schema)).toEqual({
      problems: [],
      unverified: [],
      new_names: [],
    });
  });

  it.each([MODERN, MODERN_WITH_COUNTS])(
    'row 3: a label of the other kind is wrong_kind',
    schema => {
      expect(check("g.V().hasLabel('knows')", schema).problems).toEqual([
        {
          problem: 'wrong_kind',
          as: 'vertex label',
          name: 'knows',
          line: 1,
          column: 16,
          message: "'knows' is an edge label, used here as a vertex label",
          suggestions: [],
          available: ['person', 'software'],
        },
      ]);
      expect(problems("g.V().outE('person')", schema)).toEqual([
        "wrong_kind edge label person: 'person' is a vertex label, used here as an edge label",
      ]);
    }
  );

  it.each([MODERN, MODERN_WITH_COUNTS])('row 4: a label of neither kind is unknown', schema => {
    expect(check("g.V().hasLabel('persn')", schema).problems).toEqual([
      {
        problem: 'unknown',
        as: 'vertex label',
        name: 'persn',
        line: 1,
        column: 16,
        message: "no vertex label 'persn' in the schema",
        suggestions: ['person'],
        available: ['person', 'software'],
      },
    ]);
    expect(check(`${UNKNOWN_KIND}.hasLabel('nope')`, schema).problems).toEqual([
      expect.objectContaining({
        problem: 'unknown',
        as: 'label',
        message: "no vertex or edge label 'nope' in the schema",
        available: ['created', 'knows', 'person', 'software'],
      }),
    ]);
  });

  it.each([MODERN, MODERN_WITH_COUNTS])(
    'row 5: a label of kind unknown is found in either kind',
    schema => {
      expect(check(`${UNKNOWN_KIND}.hasLabel('knows', 'person')`, schema).problems).toEqual([]);
      expect(entries(`${UNKNOWN_KIND}.hasLabel('knows', 'person')`, schema)).toEqual([
        ELEMENT_KIND,
      ]);
    }
  );

  it.each([MODERN, MODERN_WITH_COUNTS])('row 6: a map key that is any key is found', schema => {
    expect(check("g.V().valueMap().select('weight')", schema)).toEqual({
      problems: [],
      unverified: [],
      new_names: [],
    });
  });

  it.each([MODERN, MODERN_WITH_COUNTS])('row 7: a map key that is no key is unverified', schema => {
    expect(check("g.V().valueMap().select('nmae')", schema)).toEqual({
      problems: [],
      unverified: [
        {
          what: "property key 'nmae'",
          as: 'property key',
          name: 'nmae',
          line: 1,
          column: 25,
          reason:
            'not a property key in the schema; fine if it names a map key from an earlier step',
          suggestions: ['name'],
        },
      ],
      new_names: [],
    });
  });

  it.each([MODERN, MODERN_WITH_COUNTS])(
    'row 8: a key sampled on a candidate label is found',
    schema => {
      expect(check("g.V().hasLabel('person').values('age')", schema)).toEqual({
        problems: [],
        unverified: [],
        new_names: [],
      });
      expect(check("g.V().values('lang')", schema).unverified).toEqual([]);
      expect(check("g.E().values('weight')", schema).unverified).toEqual([]);
      expect(check(`${UNKNOWN_KIND}.values('weight')`, schema).problems).toEqual([]);
    }
  );

  it('row 9: a key proven absent is a problem', () => {
    expect(problems("g.V().hasLabel('software').values('age')", MODERN_WITH_COUNTS)).toEqual([
      "wrong_label vertex property key age: 'age' is not a key of software; it is a key of person",
    ]);
    expect(problems("g.V().values('weight')", MODERN_WITH_COUNTS)).toEqual([
      "wrong_kind vertex property key weight: 'weight' is not a vertex property key; it is a key of the edge labels created, knows",
    ]);
    expect(
      problems("g.V().hasLabel('employee').has('serialNumber')", ORG_CHART_WITH_COUNTS)
    ).toEqual([
      "unknown vertex property key serialNumber: no vertex property key 'serialNumber' on employee; all 42 employee vertices were sampled",
    ]);
    expect(problems("g.V().values('colour')", MODERN_WITH_COUNTS)).toEqual([
      "unknown vertex property key colour: no vertex property key 'colour' on any vertex label; all 6 vertices were sampled",
    ]);
    expect(check("g.V().hasLabel('employee').has('serialNumber')", ORG_CHART_WITH_COUNTS)).toEqual({
      problems: [
        {
          problem: 'unknown',
          as: 'vertex property key',
          name: 'serialNumber',
          line: 1,
          column: 32,
          message:
            "no vertex property key 'serialNumber' on employee; all 42 employee vertices were sampled",
          suggestions: ['serial'],
        },
      ],
      unverified: [],
      new_names: [],
    });
  });

  it('row 10: a key not proven absent is a sampled-key entry', () => {
    expect(entries("g.V().hasLabel('software').values('age')", MODERN)).toEqual([
      "vertex property key 'age' | not among the keys sampled for software; sampled on person",
    ]);
    expect(entries("g.V().values('weight')", MODERN)).toEqual([
      "vertex property key 'weight' | not among the keys sampled for any vertex label; sampled as an edge property key on created, knows; the confirming query may scan every vertex",
    ]);
    expect(entries("g.V().hasLabel('person').values('lang')", MODERN_PERSON_OVER_LIMIT)).toEqual([
      "vertex property key 'lang' | not among the keys sampled for person; sampled on software",
    ]);
    expect(check("g.E().hasLabel('knows').values('colour')", MODERN).unverified).toEqual([
      {
        what: "edge property key 'colour'",
        as: 'edge property key',
        name: 'colour',
        line: 1,
        column: 32,
        sampled_on: ['knows'],
        elsewhere: [],
        reason:
          'not among the keys sampled from up to 100 elements of knows; it may exist on elements outside the sample',
        suggestions: [],
        available: ['weight'],
        confirm: "g.E().hasLabel('knows').has('colour').limit(1).count()",
      },
    ]);
    expect(check("g.V().values('colour')", MODERN).unverified).toEqual([
      expect.objectContaining({
        sampled_on: ['person', 'software'],
        reason:
          'not among the keys sampled from up to 100 elements of each vertex label; it may exist on elements outside the sample; the confirming query may scan every vertex',
        available: ['age', 'lang', 'name'],
        confirm: "g.V().has('colour').limit(1).count()",
      }),
    ]);
  });

  it('gives the sampled-key entry of the example query', () => {
    expect(check("g.V().hasLabel('employee').has('serialNumber', 'X1')", ORG_CHART)).toEqual({
      problems: [],
      unverified: [
        {
          what: "vertex property key 'serialNumber'",
          as: 'vertex property key',
          name: 'serialNumber',
          line: 1,
          column: 32,
          sampled_on: ['employee'],
          elsewhere: [],
          reason:
            'not among the keys sampled from up to 100 elements of employee; it may exist on elements outside the sample',
          suggestions: ['serial'],
          available: ['hireDate', 'name', 'serial', 'title'],
          confirm: "g.V().hasLabel('employee').has('serialNumber').limit(1).count()",
        },
      ],
      new_names: [],
    });
  });

  it('says an empty graph has no labels', () => {
    expect(problems("g.V().hasLabel('person')", EMPTY)).toEqual([
      "unknown vertex label person: no vertex label 'person' in the schema; the schema has no labels",
    ]);
  });
});

describe('the examples of the post', () => {
  it("out('manages') is unknown with reportsTo available", () => {
    expect(check("g.V().out('manages')", ORG_CHART).problems).toEqual([
      {
        problem: 'unknown',
        as: 'edge label',
        name: 'manages',
        line: 1,
        column: 11,
        message: "no edge label 'manages' in the schema",
        suggestions: [],
        available: ['reportsTo', 'worksIn'],
      },
    ]);
  });

  it("hasLabel('person') is unknown with employee available", () => {
    const [problem] = check("g.V().hasLabel('person')", ORG_CHART).problems;
    expect(problem?.problem).toBe('unknown');
    expect(problem?.available).toContain('employee');
  });

  it("has('serialNumber') is a sampled-key entry suggesting serial first", () => {
    const result = check("g.V().hasLabel('employee').has('serialNumber')", ORG_CHART);
    expect(result.problems).toEqual([]);
    expect(result.unverified[0]?.suggestions?.[0]).toBe('serial');
  });

  it('gives one problem and one sampled-key entry for the whole example', () => {
    const query = "g.V().hasLabel('employee').has('serialNumber', 'X1').out('manages')";
    const result = check(query, ORG_CHART);
    expect(result.problems.map(p => [p.name, p.column])).toEqual([['manages', 58]]);
    expect(result.unverified.map(e => [e.name, e.column])).toEqual([['serialNumber', 32]]);
    const walked = walk(query);
    expect(valueTypesEntry(walked.valueCount, walked.firstValue)).toEqual({
      what: 'value types',
      count: 1,
      first: { line: 1, column: 48 },
      reason:
        'values are not checked against property or id types; the schema does not record TinkerPop types',
    });
  });
});

describe('names sampled on other labels', () => {
  it("has('contact', 'phone') is found when no label is fixed, contact being sampled on company", () => {
    expect(check("g.V().has('contact', 'phone')", ORG_CHART)).toEqual({
      problems: [],
      unverified: [],
      new_names: [],
    });
  });

  it("has('contact', 'phone') on employee names company where it was sampled", () => {
    const query = "g.V().hasLabel('employee').has('contact', 'phone')";
    expect(check(query, ORG_CHART).unverified).toEqual([
      expect.objectContaining({
        sampled_on: ['employee'],
        elsewhere: ['company'],
        reason: 'not among the keys sampled for employee; sampled on company',
        confirm: "g.V().hasLabel('employee').has('contact').limit(1).count()",
      }),
    ]);
    expect(problems(query, ORG_CHART_WITH_COUNTS)).toEqual([
      "wrong_label vertex property key contact: 'contact' is not a key of employee; it is a key of company",
    ]);
  });
});

describe('kind unknown', () => {
  it('checks against both kinds, confirms with union and adds one element kind entry', () => {
    const result = check(`${UNKNOWN_KIND}.values('colour').select('a').values('hue')`, MODERN);
    expect(result.problems).toEqual([]);
    expect(result.unverified).toEqual([
      expect.objectContaining({
        what: "property key 'colour'",
        as: 'property key',
        sampled_on: ['person', 'software', 'knows', 'created'],
        reason:
          'not among the keys sampled from up to 100 elements of each label; it may exist on elements outside the sample; the confirming query may scan every vertex and edge',
        available: ['age', 'lang', 'name', 'weight'],
        confirm:
          "g.union(__.V().has('colour').limit(1), __.E().has('colour').limit(1)).limit(1).count()",
      }),
      expect.objectContaining({ what: "property key 'hue'" }),
      {
        what: 'element kind',
        reason:
          'some names were checked against both vertex and edge labels because the element kind could not be determined',
      },
    ]);
  });

  it('is unknown when no label of either kind was sampled with the key, all counted', () => {
    expect(problems(`${UNKNOWN_KIND}.values('colour')`, MODERN_WITH_COUNTS)).toEqual([
      "unknown property key colour: no property key 'colour' on any label; all 12 vertices and edges were sampled",
    ]);
  });
});

describe('meta-property keys', () => {
  const forms: [string, number, number][] = [
    ['sideEffect/Property.feature', 285, 3],
    ['map/AddVertex.feature', 705, 3],
    ['patterns/Lookup.feature', 488, 1],
    ['branch/Local.feature', 324, 1],
    ['filter/Drop.feature', 101, 1],
  ];
  const corpus = featureTraversals();

  it.each(forms)('%s:%d gives no problems and %d meta-property entries', (file, line, count) => {
    const feature = corpus.find(t => t.file === file && t.line === line);
    if (!feature) {
      throw new Error(`no traversal at ${file}:${line}`);
    }
    const walked = walk(feature.traversal);
    const result = checkReferences(walked.references, ORG_CHART);
    expect(result.problems).toEqual([]);
    const meta = [...walked.unverified, ...result.unverified].filter(
      e => e.as === 'meta-property key'
    );
    expect(meta).toHaveLength(count);
  });

  it("checks properties().hasKey('nmae') as a key of the parent kind", () => {
    const query = "g.V().properties().hasKey('nmae')";
    expect(check(query, MODERN).unverified).toEqual([
      expect.objectContaining({
        what: "vertex property key 'nmae'",
        as: 'vertex property key',
        suggestions: ['name'],
      }),
    ]);
    expect(problems(query, MODERN_WITH_COUNTS)).toEqual([
      "unknown vertex property key nmae: no vertex property key 'nmae' on any vertex label; all 6 vertices were sampled",
    ]);
  });
});

describe('near matches and available names', () => {
  it('lists at most 25 available labels and counts the rest', () => {
    const [problem] = check("g.V().hasLabel('label99')", MANY_LABELS).problems;
    expect(problem?.available).toHaveLength(25);
    expect(problem?.available?.[0]).toBe('label01');
    expect(problem?.available_more).toBe(5);
  });

  it('suggests T.label and T.id first for label and id used as keys', () => {
    expect(
      check("g.V().hasLabel('person').values('label')", MODERN).unverified[0]?.suggestions
    ).toEqual(['use T.label, or label(), for the element label']);
    expect(check("g.V().valueMap().select('id')", MODERN).unverified[0]?.suggestions).toEqual([
      'use T.id, or id(), for the element id',
    ]);
  });
});

describe('new names', () => {
  it('lists written names the schema lacks, with near matches', () => {
    expect(check("g.addV('employe').property('nickname', 'x')", ORG_CHART)).toEqual({
      problems: [],
      unverified: [],
      new_names: [
        { name: 'employe', as: 'vertex label', line: 1, column: 8, suggestions: ['employee'] },
        { name: 'nickname', as: 'vertex property key', line: 1, column: 28, suggestions: ['name'] },
      ],
    });
  });

  it('lists nothing for written names the schema has', () => {
    expect(check("g.addV('employee').property('serial', 'x')", ORG_CHART_WITH_COUNTS)).toEqual({
      problems: [],
      unverified: [],
      new_names: [],
    });
  });
});

describe('confirm queries', () => {
  it("quote a name holding ', \\ and a newline so that it decodes back", () => {
    const name = "it's a\\b\nc\u0001";
    const [entry] = checkReferences([reference({ name })], MODERN).unverified;
    const confirm = entry?.confirm ?? '';
    expect(confirm).toBe("g.V().has('it\\'s a\\\\b\\nc\\u0001').limit(1).count()");
    expect(parseGremlin(confirm).errors).toEqual([]);
    expect(walk(confirm).references.map(ref => ref.name)).toEqual([name]);
  });

  it('escapes the short control characters by name', () => {
    expect(gremlinString('\b\t\n\f\r')).toBe("'\\b\\t\\n\\f\\r'");
  });
});

describe('unproven outcomes', () => {
  it('are never key problems without counts', () => {
    const queries = [
      "g.V().hasLabel('software').values('age')",
      "g.V().values('weight')",
      "g.V().values('colour')",
      "g.E().hasLabel('knows').has('nme')",
      `${UNKNOWN_KIND}.values('colour')`,
      "g.V().properties().hasKey('nmae')",
      "g.V().valueMap().select('nmae')",
    ];
    for (const query of queries) {
      expect([query, check(query, MODERN).problems]).toEqual([query, []]);
    }
  });

  it('are never key problems when a candidate label has more elements than are sampled', () => {
    const queries = [
      "g.V().hasLabel('person').values('lang')",
      "g.V().hasLabel('person', 'software').values('colour')",
      "g.V().values('weight')",
      "g.V().values('colour')",
      `${UNKNOWN_KIND}.values('colour')`,
      "g.V().properties().hasKey('nmae')",
    ];
    for (const query of queries) {
      expect([query, check(query, MODERN_PERSON_OVER_LIMIT).problems]).toEqual([query, []]);
    }
  });
});
