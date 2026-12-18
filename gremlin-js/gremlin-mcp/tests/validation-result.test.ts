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
 * @fileoverview Tests for the result of query validation: the decision, the checks and the summary lines.
 */

import { describe, it, expect, beforeEach } from '@jest/globals';
import { Effect } from 'effect';
import { validateQuery, type ValidationResult } from '../src/validation/index.js';
import {
  decide,
  NO_TRAVERSAL,
  type Problem,
  type ResultInput,
  type SchemaUse,
} from '../src/validation/result.js';
import type { SchemaEntry } from '../src/validation/schema-check.js';
import { createSchemaAccess } from '../src/validation/schema-access.js';
import { SCHEMA_GENERATION_TIMEOUT_QUERY } from '../src/gremlin/schema-generator.js';
import { Errors, type GremlinConnectionError, type GremlinQueryError } from '../src/errors.js';
import type { GraphSchema } from '../src/gremlin/types.js';
import { TOOL_NAMES } from '../src/constants.js';
import { resetGremlinConnectivityStateForTests } from '../src/connectivity-state.js';
import { stubGremlinService } from './server-fixtures.js';
import { GENERATED_AT, MODERN, ORG_CHART } from './schema-fixtures.js';

const ALL_TOOLS: ReadonlySet<string> = new Set([
  ...Object.values(TOOL_NAMES),
  'validate_gremlin_query',
]);
const WITHOUT_SCHEMA_GROUP: ReadonlySet<string> = new Set(
  [...ALL_TOOLS].filter(
    name => name !== TOOL_NAMES.GET_GRAPH_SCHEMA && name !== TOOL_NAMES.REFRESH_SCHEMA_CACHE
  )
);
const OTHER_TOOL_NAMES = Object.values(TOOL_NAMES);

const LINE_STARTS = [
  'Problem:',
  'Unverified:',
  'Problems found:',
  'No problems found:',
  'Schema:',
  'Read-only:',
];

/** A graph whose next schema read each test controls, counting the reads. */
class Graph {
  next: GraphSchema | GremlinConnectionError | GremlinQueryError = MODERN;
  getSchemaCalls = 0;
  access = createSchemaAccess();

  use(registeredTools: ReadonlySet<string>) {
    this.access = createSchemaAccess({ registeredTools });
  }

  validate(
    query: string,
    options: { endpoint?: boolean; registeredTools?: ReadonlySet<string> } = {}
  ): Promise<ValidationResult> {
    const layer = stubGremlinService({
      getSchema: Effect.suspend(() => {
        this.getSchemaCalls++;
        const next = this.next;
        return '_tag' in next ? Effect.fail(next) : Effect.succeed(next);
      }),
      getCachedSchema: Effect.succeed(null),
      getStatus: Effect.succeed({ status: 'connected' }),
    });
    return Effect.runPromise(
      Effect.provide(
        validateQuery(query, {
          endpoint: options.endpoint ?? true,
          registeredTools: options.registeredTools ?? ALL_TOOLS,
          schemaAccess: this.access,
        }),
        layer
      )
    );
  }
}

let graph: Graph;

beforeEach(() => {
  resetGremlinConnectivityStateForTests();
  graph = new Graph();
  graph.use(ALL_TOOLS);
});

const lines = (result: ValidationResult) => result.summary.split('\n');
const schemaLines = (result: ValidationResult) =>
  lines(result).filter(line => line.startsWith('Schema:'));

/** Every summary line starts with an outcome word, and the overall line matches the result. */
function expectWellFormed(result: ValidationResult): void {
  const all = lines(result);
  for (const line of all) {
    expect(LINE_STARTS.some(start => line.startsWith(start))).toBe(true);
  }
  const overall = {
    problems_found: 'Problems found:',
    unverified: 'Unverified: no problems found',
    no_problems_found: 'No problems found:',
  }[result.result];
  expect(all[0]!.startsWith(overall)).toBe(true);
  const problems = (result.problems?.length ?? 0) + (result.syntax.error ? 1 : 0);
  const entries = result.unverified?.length ?? 0;
  const schema = result.schema.used ? 1 : 0;
  const readOnly = result.syntax.valid ? 1 : 0;
  expect(all).toHaveLength(1 + problems + entries + schema + readOnly);
  expect(all[all.length - 1]!.startsWith('Read-only:')).toBe(readOnly === 1);
  expect(all.slice(1, 1 + problems).every(line => line.startsWith('Problem:'))).toBe(true);
  expect(
    all.slice(1 + problems, 1 + problems + entries).every(line => line.startsWith('Unverified:'))
  ).toBe(true);
  for (const line of all.slice(1 + problems)) {
    expect(line.startsWith('No ')).toBe(false);
    expect(line).not.toContain('is not a key');
  }
  expect(result.summary).not.toMatch(/\bvalid\b/);
}

describe('decision', () => {
  const entries: Record<string, SchemaEntry> = {
    'value types': {
      what: 'value types',
      count: 1,
      first: { line: 1, column: 1 },
      reason: 'values are not checked against property or id types',
    },
    'labels and property keys': {
      what: 'labels and property keys',
      reason: 'no graph is configured',
    },
    'sampled key': {
      what: "property key 'k'",
      as: 'property key',
      name: 'k',
      reason: 'not among the keys sampled',
      confirm: "g.union(__.V().has('k').limit(1), __.E().has('k').limit(1)).limit(1).count()",
    },
    'meta-property key': {
      what: "meta-property key 'k'",
      as: 'meta-property key',
      name: 'k',
      reason: 'the schema does not list meta-properties',
    },
    variable: { what: 'argument of has()', reason: "variable 'x': not checked" },
    'element kind': { what: 'element kind', reason: 'checked against both' },
  };
  const labelProblem: Problem = {
    problem: 'unknown',
    as: 'vertex label',
    name: 'x',
    line: 1,
    column: 1,
    message: "no vertex label 'x' in the schema",
    suggestions: [],
  };
  const schemas: Record<string, SchemaUse> = {
    used: { used: true, generated_at: GENERATED_AT },
    'no references': { used: false, reason: 'none', cause: 'no_references' },
    'no endpoint': { used: false, reason: 'none', cause: 'no_endpoint' },
    unreachable: { used: false, reason: 'none', cause: 'unreachable' },
    'generation failed': { used: false, reason: 'none', cause: 'generation_failed' },
    'syntax invalid': { used: false, reason: 'none', cause: 'syntax_invalid' },
  };
  const problemSets: Record<string, Problem[]> = {
    none: [],
    label: [labelProblem],
    'no traversal': [NO_TRAVERSAL],
  };
  const entrySets: Record<string, SchemaEntry[]> = {
    none: [],
    ...Object.fromEntries(Object.entries(entries).map(([name, entry]) => [name, [entry]])),
  };

  const cases: Array<[string, ResultInput]> = [];
  for (const valid of [true, false]) {
    for (const [schemaName, schema] of Object.entries(schemas)) {
      for (const [problemName, problems] of Object.entries(problemSets)) {
        for (const [entryName, unverified] of Object.entries(entrySets)) {
          for (const hasReferences of [true, false]) {
            cases.push([
              `valid ${valid}, schema ${schemaName}, problems ${problemName}, entry ${entryName}, references ${hasReferences}`,
              {
                syntax: { valid, traversals: 1 },
                schema,
                hasReferences,
                problems,
                unverified,
                newNames: [],
                registeredTools: ALL_TOOLS,
              },
            ]);
          }
        }
      }
    }
  }

  it.each(cases)('%s', (_name, input) => {
    const { result, checks } = decide(input);
    const failed = !input.syntax.valid || input.problems.length > 0;
    expect(result).toBe(
      failed ? 'problems_found' : input.unverified.length > 0 ? 'unverified' : 'no_problems_found'
    );
    if (input.unverified.length > 0) {
      expect(result).not.toBe('no_problems_found');
    }
    expect(checks.syntax).toBe(input.syntax.valid ? 'passed' : 'failed');
    const namesUnverified = input.unverified.some(
      e => e.what !== 'value types' && e.what !== 'labels and property keys'
    );
    let expected: string;
    if (input.problems.some(p => p.problem !== 'no_traversal')) expected = 'failed';
    else if (!input.syntax.valid || (!input.schema.used && input.schema.cause !== 'no_references'))
      expected = 'unverified';
    else if (!input.hasReferences) expected = 'none_used';
    else if (namesUnverified) expected = 'partly_verified';
    else expected = 'passed';
    expect(checks.labels_and_keys).toBe(expected);
    expect(checks.value_types).toBe(
      !input.syntax.valid || input.unverified.some(e => e.what === 'value types')
        ? 'unverified'
        : 'none_used'
    );
  });
});

describe('validateQuery results', () => {
  it('offline g.V().count() is no_problems_found with no labels or keys used, and reads no schema', async () => {
    const result = await graph.validate('g.V().count()', { endpoint: false });
    expect(result.result).toBe('no_problems_found');
    expect(result.checks).toEqual({
      syntax: 'passed',
      labels_and_keys: 'none_used',
      value_types: 'none_used',
    });
    expect(result.schema).toEqual({
      used: false,
      reason: 'the query names no labels or property keys',
    });
    expect(graph.getSchemaCalls).toBe(0);
    expect(schemaLines(result)).toEqual([]);
    expectWellFormed(result);
  });

  it('online g.V().count() reads no schema', async () => {
    const result = await graph.validate('g.V().count()');
    expect(result.result).toBe('no_problems_found');
    expect(result.checks.labels_and_keys).toBe('none_used');
    expect(graph.getSchemaCalls).toBe(0);
    expect(schemaLines(result)).toEqual([]);
  });

  it('a sampled-key entry alone is unverified and partly verified', async () => {
    graph.next = ORG_CHART;
    const result = await graph.validate("g.V().hasLabel('employee').has('serialNumber')");
    expect(result.result).toBe('unverified');
    expect(result.checks).toEqual({
      syntax: 'passed',
      labels_and_keys: 'partly_verified',
      value_types: 'none_used',
    });
    expect(result.unverified).toHaveLength(1);
    expect(result.problems).toBeUndefined();
    expect(lines(result)[0]).toBe(
      'Unverified: no problems found, but 1 item could not be checked. Review them before relying on the query.'
    );
    const schema = schemaLines(result);
    expect(schema).toHaveLength(1);
    expect(schema[0]).toContain(TOOL_NAMES.REFRESH_SCHEMA_CACHE);
    expectWellFormed(result);
  });

  it('a value alone is unverified, never no_problems_found', async () => {
    const result = await graph.validate("g.V().hasLabel('person').has('name', 'marko')");
    expect(result.result).toBe('unverified');
    expect(result.checks).toEqual({
      syntax: 'passed',
      labels_and_keys: 'passed',
      value_types: 'unverified',
    });
    expectWellFormed(result);
  });

  it('a schema-checked no_problems_found result has one schema line naming refresh_schema_cache', async () => {
    const result = await graph.validate("g.V().hasLabel('person').values('name')");
    expect(result.result).toBe('no_problems_found');
    expect(result.checks).toEqual({
      syntax: 'passed',
      labels_and_keys: 'passed',
      value_types: 'none_used',
    });
    expect(result.schema).toEqual({ used: true, generated_at: GENERATED_AT });
    expect(lines(result)).toEqual([
      'No problems found: the syntax and every label and property key the query names were checked. Nothing to fix.',
      `Schema: checked against the schema generated at ${GENERATED_AT}. If the graph changed since, call refresh_schema_cache and validate again.`,
      'Read-only: yes.',
    ]);
    expect(graph.getSchemaCalls).toBe(1);
  });

  it('a problems_found result that used the schema has the schema line', async () => {
    const result = await graph.validate("g.V().hasLabel('persn').values('name')");
    expect(result.result).toBe('problems_found');
    expect(result.checks.labels_and_keys).toBe('failed');
    const schema = schemaLines(result);
    expect(schema).toHaveLength(1);
    expect(schema[0]).toContain(TOOL_NAMES.REFRESH_SCHEMA_CACHE);
    expect(lines(result)[1]).toBe(
      `Problem: no vertex label 'persn' in the schema; near match 'person'; available: person, software. Fix the name and validate again; if the graph changed since ${GENERATED_AT}, call refresh_schema_cache first.`
    );
    expectWellFormed(result);
  });

  it('without the schema group no line names a tool', async () => {
    graph.use(WITHOUT_SCHEMA_GROUP);
    for (const query of [
      "g.V().hasLabel('person').values('name')",
      "g.V().hasLabel('persn')",
      "g.V().hasLabel('person').values('nmae').path().by('agee')",
    ]) {
      const result = await graph.validate(query, { registeredTools: WITHOUT_SCHEMA_GROUP });
      expect(result.schema.used).toBe(true);
      const schema = schemaLines(result);
      expect(schema).toEqual([
        `Schema: checked against the schema generated at ${GENERATED_AT}, which may be up to 5 minutes old. If the graph changed since, validate again after that.`,
      ]);
      for (const line of lines(result)) {
        for (const tool of OTHER_TOOL_NAMES.filter(t => !WITHOUT_SCHEMA_GROUP.has(t))) {
          expect(line).not.toContain(tool);
        }
      }
      expectWellFormed(result);
    }
  });

  it('writes "cached by gremlin-mcp" when the schema has no generated_at', async () => {
    graph.next = { vertices: [{ label: 'person', properties: [] }], edges: [], edge_patterns: [] };
    const result = await graph.validate("g.V().hasLabel('person')");
    expect(result.schema).toEqual({ used: true });
    expect(schemaLines(result)).toEqual([
      'Schema: checked against the schema cached by gremlin-mcp. If the graph changed since, call refresh_schema_cache and validate again.',
    ]);
  });

  it('offline, a query that names labels has no schema line and says why nothing was checked', async () => {
    const result = await graph.validate("g.V().hasLabel('person')", { endpoint: false });
    expect(graph.getSchemaCalls).toBe(0);
    expect(result.result).toBe('unverified');
    expect(result.checks.labels_and_keys).toBe('unverified');
    expect(result.schema).toEqual({ used: false, reason: 'no graph is configured' });
    expect(result.unverified).toEqual([
      { what: 'labels and property keys', reason: 'no graph is configured' },
    ]);
    expect(lines(result)).toEqual([
      'Unverified: no problems found, but 1 item could not be checked. Review them before relying on the query.',
      "Unverified: labels and property keys were not checked: no graph is configured. Check them against the graph's schema yourself.",
      'Read-only: yes.',
    ]);
    expectWellFormed(result);
  });

  it('a connection failure has no schema line', async () => {
    graph.next = Errors.connection('connection refused');
    const result = await graph.validate("g.V().hasLabel('person')");
    expect(result.schema).toEqual({
      used: false,
      reason: 'the graph could not be reached: Connection error: connection refused',
    });
    expect(schemaLines(result)).toEqual([]);
    expect(lines(result)).toContain(
      'Unverified: labels and property keys were not checked: the graph could not be reached: Connection error: connection refused. Validate again when the graph is reachable.'
    );
    expect(result.checks.labels_and_keys).toBe('unverified');
    expectWellFormed(result);
  });

  it('a generation failure and a remembered failure have no schema line', async () => {
    graph.next = Errors.query('Schema generation timed out', SCHEMA_GENERATION_TIMEOUT_QUERY);
    const failed = await graph.validate("g.V().hasLabel('person')");
    expect(schemaLines(failed)).toEqual([]);
    expect(lines(failed)).toContain(
      'Unverified: labels and property keys were not checked: the schema could not be generated: Query failed: Schema generation timed out. Validate again later, or call refresh_schema_cache to retry.'
    );
    const remembered = await graph.validate("g.V().hasLabel('person')");
    expect(graph.getSchemaCalls).toBe(1);
    expect(remembered.schema.used).toBe(false);
    expect(schemaLines(remembered)).toEqual([]);
    const line = lines(remembered).find(l => l.startsWith('Unverified: labels and property keys'));
    expect(line).toMatch(
      /^Unverified: labels and property keys were not checked: schema generation failed at \S+: Query failed: Schema generation timed out; call refresh_schema_cache to retry\. Validate again later\.$/
    );
    expectWellFormed(remembered);
  });

  it('a syntax error is problems_found with no schema read', async () => {
    const result = await graph.validate("g.V().outt('x')");
    expect(graph.getSchemaCalls).toBe(0);
    expect(result.result).toBe('problems_found');
    expect(result.checks).toEqual({
      syntax: 'failed',
      labels_and_keys: 'unverified',
      value_types: 'unverified',
    });
    expect(result.schema).toEqual({ used: false, reason: 'the query does not parse' });
    expect(result.syntax.valid).toBe(false);
    expect(result.syntax.error).toMatchObject({ line: 1, column: 7 });
    expect(lines(result)).toEqual([
      'Problems found: 1 problem. Fix the problems and validate again.',
      "Problem: 'outt' is not a Gremlin step (line 1, column 7). Fix the syntax and validate again.",
    ]);
    expectWellFormed(result);
  });

  it.each(["''", 'g', 'g.withBulk(false)'])(
    '%s holds no traversal and is problems_found',
    async query => {
      const result = await graph.validate(query);
      expect(result.result).toBe('problems_found');
      expect(result.problems).toEqual([
        { problem: 'no_traversal', message: 'No traversal found.' },
      ]);
      expect(lines(result)[1]).toBe(
        'Problem: no traversal found. Write a traversal that starts with g.'
      );
      expectWellFormed(result);
    }
  );

  it('has one line per problem and per entry', async () => {
    const result = await graph.validate(
      "g.V().hasLabel('persn').out('knws').has('nmae', 'x').valueMap().select('agee')"
    );
    expect(result.result).toBe('problems_found');
    expect(result.problems!.length).toBeGreaterThan(1);
    expect(result.unverified!.length).toBeGreaterThan(1);
    expectWellFormed(result);
  });

  it('writes the two sampled-key lines exactly', async () => {
    graph.next = ORG_CHART;
    const serial = await graph.validate("g.V().hasLabel('employee').has('serialNumber')");
    expect(lines(serial)).toContain(
      "Unverified: property key 'serialNumber' is not among the sampled keys of any label; near match 'serial'. To check, run g.union(__.V().has('serialNumber').limit(1), __.E().has('serialNumber').limit(1)).limit(1).count()"
    );
    const colour = await graph.validate("g.V().hasLabel('employee').has('colour')");
    expect(lines(colour)).toContain(
      "Unverified: property key 'colour' is not among the sampled keys of any label; no near match. To check, run g.union(__.V().has('colour').limit(1), __.E().has('colour').limit(1)).limit(1).count()"
    );
  });

  it('builds the org-chart example field by field', async () => {
    graph.next = ORG_CHART;
    const result = await graph.validate(
      "g.V().hasLabel('employee').has('serialNumber', 'X1').out('manages')"
    );
    expect(result.result).toBe('problems_found');
    expect(lines(result)).toEqual([
      'Problems found: 1 problem, 2 unverified. Fix the problems and validate again.',
      `Problem: no edge label 'manages' in the schema; available: reportsTo, worksIn. Fix the name and validate again; if the graph changed since ${GENERATED_AT}, call refresh_schema_cache first.`,
      "Unverified: property key 'serialNumber' is not among the sampled keys of any label; near match 'serial'. To check, run g.union(__.V().has('serialNumber').limit(1), __.E().has('serialNumber').limit(1)).limit(1).count()",
      'Unverified: 1 value(s) are not checked against property or id types; the schema does not record TinkerPop types. Check that each value has the type of its property or id.',
      `Schema: checked against the schema generated at ${GENERATED_AT}. If the graph changed since, call refresh_schema_cache and validate again.`,
      'Read-only: yes.',
    ]);
    expect(result.checks).toEqual({
      syntax: 'passed',
      labels_and_keys: 'failed',
      value_types: 'unverified',
    });
    expect(result.syntax).toEqual({ valid: true, traversals: 1 });
    expect(result.schema).toEqual({ used: true, generated_at: GENERATED_AT });
    expect(result.problems).toEqual([
      {
        problem: 'unknown',
        as: 'edge label',
        name: 'manages',
        line: 1,
        column: 58,
        message: "no edge label 'manages' in the schema",
        suggestions: [],
        available: ['reportsTo', 'worksIn'],
      },
    ]);
    expect(result.unverified).toEqual([
      {
        what: "property key 'serialNumber'",
        as: 'property key',
        name: 'serialNumber',
        line: 1,
        column: 32,
        reason:
          'not among the keys sampled from up to 100 elements of each label; it may exist on elements outside the sample; the confirming query may scan every vertex and edge',
        suggestions: ['serial'],
        available: ['contact', 'hireDate', 'name', 'serial', 'since', 'title'],
        confirm:
          "g.union(__.V().has('serialNumber').limit(1), __.E().has('serialNumber').limit(1)).limit(1).count()",
      },
      {
        what: 'value types',
        count: 1,
        first: { line: 1, column: 48 },
        reason:
          'values are not checked against property or id types; the schema does not record TinkerPop types',
      },
    ]);
    expect(result.new_names).toBeUndefined();
    expect(Object.keys(result)).toEqual([
      'result',
      'summary',
      'checks',
      'syntax',
      'schema',
      'problems',
      'unverified',
      'read_only',
    ]);
    expect(result.read_only).toBe('yes');
  });
});
