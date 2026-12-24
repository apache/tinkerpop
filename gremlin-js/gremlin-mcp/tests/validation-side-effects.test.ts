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
 * @fileoverview Tests for the side-effect classification of a query and the read_only field of its validation.
 */

import { describe, it, expect } from '@jest/globals';
import { Effect } from 'effect';
import { readFileSync } from 'fs';
import path from 'path';
import { validateQuery, type ValidationResult } from '../src/validation/index.js';
import { parseQuery } from '../src/validation/parse.js';
import {
  classifySideEffects,
  DEFAULT_SIDE_EFFECT_TABLE,
  type SideEffectTable,
} from '../src/validation/side-effects.js';
import type { SchemaAccessResult } from '../src/validation/schema-access.js';
import { TOOL_NAMES } from '../src/constants.js';
import { featureTraversals, featuresDir, grammarPath } from './repo-files.js';

const NO_SCHEMA: Effect.Effect<SchemaAccessResult> = Effect.dieMessage(
  'the schema is not read offline'
);

/** Validates offline, so no schema is read. */
function validate(
  query: string,
  options: {
    sideEffectTable?: SideEffectTable;
    onUnclassifiedSteps?: (steps: readonly string[]) => Effect.Effect<void>;
  } = {}
): ValidationResult {
  return Effect.runSync(
    validateQuery(query, {
      endpoint: false,
      registeredTools: new Set(Object.values(TOOL_NAMES)),
      schemaAccess: NO_SCHEMA,
      ...options,
    })
  );
}

const classify = (query: string) => classifySideEffects(parseQuery(query));

describe('classifySideEffects', () => {
  it.each(["g.V().hasLabel('person').out('knows').values('name')", 'g.V().asNumber()'])(
    '%s is read-only',
    query => {
      expect(classify(query)).toEqual({
        readOnly: 'yes',
        mutating: [],
        unknownEffects: [],
        unclassified: [],
      });
    }
  );

  it.each([
    ["g.V().property('name', 'x')", ['property']],
    ['g.V().drop()', ['drop']],
    ["g.mergeV([name: 'x']).option(Merge.onCreate, [name: 'x', age: 1])", ['mergeV']],
    ["g.V().addLabel('x')", ['addLabel']],
    ["g.V().sideEffect(__.addV('x'))", ['addV']],
    ['g.V().union(__.out(), __.drop())', ['drop']],
    ["g.io('f').read()", ['io', 'read']],
  ])('%s writes', (query, mutating) => {
    const effects = classify(query);
    expect(effects.readOnly).toBe('no');
    expect(effects.mutating).toEqual(mutating);
  });

  it.each([
    ["g.call('tinker.search')", ['call']],
    ['g.withStrategies(ReadOnlyStrategy).V()', ['withStrategies']],
    ['g.withoutStrategies(ReadOnlyStrategy).V()', ['withoutStrategies']],
    ['g.V().pageRank()', ['pageRank']],
    ['g.tx().commit()', ['tx']],
  ])('%s has unknown effects', (query, unknownEffects) => {
    expect(classify(query)).toEqual({
      readOnly: 'unknown',
      mutating: [],
      unknownEffects,
      unclassified: [],
    });
  });

  it('lists each step once, in order of first occurrence', () => {
    expect(classify("g.addV('a').property('x', 1).addV('b').call('c').property('y', 2)")).toEqual({
      readOnly: 'no',
      mutating: ['addV', 'property'],
      unknownEffects: ['call'],
      unclassified: [],
    });
  });

  it('reports a step in no set of the table as unclassified', () => {
    const read = new Set(DEFAULT_SIDE_EFFECT_TABLE.read);
    read.delete('out');
    const effects = classifySideEffects(parseQuery('g.V().out().out()'), {
      ...DEFAULT_SIDE_EFFECT_TABLE,
      read,
    });
    expect(effects).toEqual({
      readOnly: 'unknown',
      mutating: [],
      unknownEffects: [],
      unclassified: ['out'],
    });
  });
});

describe('read_only in the result', () => {
  it('is yes for a read, with the read-only line last', () => {
    const result = validate('g.V().count()');
    expect(result.read_only).toBe('yes');
    expect(result.known_mutating_steps).toBeUndefined();
    expect(result.steps_with_unknown_effects).toBeUndefined();
    expect(result.summary.split('\n').pop()).toBe('Read-only: yes.');
  });

  it('is no for a write, with the mutating steps', () => {
    const result = validate('g.V().drop()');
    expect(result.read_only).toBe('no');
    expect(result.known_mutating_steps).toEqual(['drop']);
    expect(result.steps_with_unknown_effects).toBeUndefined();
    expect(result.summary.split('\n').pop()).toBe(
      'Read-only: no (drop). Do not run it just to test it.'
    );
  });

  it('gives both lists for addV and call', () => {
    const result = validate("g.addV('x').call('y')");
    expect(result.read_only).toBe('no');
    expect(result.known_mutating_steps).toEqual(['addV']);
    expect(result.steps_with_unknown_effects).toEqual(['call']);
    expect(result.unverified).toContainEqual({
      what: 'side effects',
      reason: 'the effects of call cannot be determined statically',
    });
    expect(result.summary.split('\n')).toContain(
      'Unverified: the effects of call cannot be determined statically. Do not run it just to test it.'
    );
  });

  it('is absent on a syntax error', () => {
    const result = validate("g.V().outt('x')");
    expect(result.result).toBe('problems_found');
    expect(result.read_only).toBeUndefined();
    expect(result.summary).not.toContain('Read-only:');
  });

  it.each([
    "g.call('tinker.search')",
    'g.withStrategies(ReadOnlyStrategy).V()',
    'g.tx().begin()',
    'g.tx().commit()',
    'g.tx().rollback()',
  ])('%s is unverified', query => {
    const result = validate(query);
    expect(result.read_only).toBe('unknown');
    expect(result.result).toBe('unverified');
    expect(result.checks.labels_and_keys).not.toBe('partly_verified');
    expect(result.unverified).toContainEqual(expect.objectContaining({ what: 'side effects' }));
    expect(result.summary.split('\n').pop()).toMatch(
      /^Read-only: unknown \(.+\)\. Do not run it just to test it\.$/
    );
  });

  it.each(['g.tx().begin()', 'g.tx().commit()', 'g.tx().rollback()'])(
    '%s is one traversal whose tx effects are unknown',
    query => {
      const result = validate(query);
      expect(result.syntax).toMatchObject({ valid: true, traversals: 1 });
      expect(result.steps_with_unknown_effects).toEqual(['tx']);
    }
  );

  it('a step missing from the table is never no_problems_found, and is reported to the caller', () => {
    const read = new Set(DEFAULT_SIDE_EFFECT_TABLE.read);
    read.delete('count');
    const reported: string[][] = [];
    const result = validate('g.V().count()', {
      sideEffectTable: { ...DEFAULT_SIDE_EFFECT_TABLE, read },
      onUnclassifiedSteps: steps => Effect.sync(() => void reported.push([...steps])),
    });
    expect(result.result).toBe('unverified');
    expect(result.read_only).toBe('unknown');
    expect(result.steps_with_unknown_effects).toEqual(['count']);
    expect(reported).toEqual([['count']]);
  });
});

describe('side-effect table coverage', () => {
  const STEP_RULE =
    /^\s*(traversalMethod|traversalSourceSpawnMethod|traversalSourceSelfMethod|traversalTerminalMethod)_([A-Za-z]+)\s*$/;
  const grammarSteps = new Set(
    readFileSync(grammarPath(), 'utf8')
      .split('\n')
      .map(line => STEP_RULE.exec(line)?.[2])
      .filter((name): name is string => name !== undefined)
  );
  const sets = Object.entries(DEFAULT_SIDE_EFFECT_TABLE) as [string, ReadonlySet<string>][];

  it('finds the steps of the grammar', () => {
    expect(grammarSteps.size).toBeGreaterThan(100);
  });

  it('puts every step of the grammar in exactly one set', () => {
    const wrong = [...grammarSteps]
      .map(step => ({ step, in: sets.filter(([, set]) => set.has(step)).map(([name]) => name) }))
      .filter(entry => entry.in.length !== 1);
    expect(wrong).toEqual([]);
  });

  it('holds no step the grammar lacks', () => {
    const extra = sets.flatMap(([name, set]) =>
      [...set].filter(step => !grammarSteps.has(step)).map(step => `${name}: ${step}`)
    );
    expect(extra).toEqual([]);
  });
});

/** Scenarios that check the graph afterwards but only read, with the reason. */
const READ_ONLY_GRAPH_CHECKS: readonly { file: string; scenario: string; reason: string }[] = [
  {
    file: path.join('map', 'Select.feature'),
    scenario: 'g_V_asXa_bX_out_asXcX_path_selectXkeysX',
    reason: 'it only counts the results of the traversal',
  },
];

describe('side effects of the feature file traversals', () => {
  const dir = featuresDir();
  const texts = new Map<string, string[]>();
  const fileLines = (file: string): string[] => {
    let lines = texts.get(file);
    if (!lines) {
      lines = readFileSync(path.join(dir, file), 'utf8').split('\n');
      texts.set(file, lines);
    }
    return lines;
  };

  /** Whether the scenario holding the traversal checks the graph after it with "the graph should return". */
  const checksGraph = (file: string, line: number): boolean => {
    const lines = fileLines(file);
    for (let i = line; i < lines.length && !/^\s*Scenario/.test(lines[i]!); i++) {
      if (/^\s*And the graph should return\b/.test(lines[i]!)) {
        return true;
      }
    }
    return false;
  };

  const traversals = featureTraversals();

  it('gives every traversal a read_only', () => {
    const missing = traversals
      .filter(({ traversal }) => validate(traversal).read_only === undefined)
      .map(({ file, line, scenario }) => `${file}:${line} ${scenario}`);
    expect(missing).toEqual([]);
  });

  it('never calls a traversal checked with "the graph should return" read-only', () => {
    const wrong = traversals
      .filter(({ file, line }) => checksGraph(file, line))
      .filter(
        ({ file, scenario }) =>
          !READ_ONLY_GRAPH_CHECKS.some(e => e.file === file && e.scenario === scenario)
      )
      .filter(({ traversal }) => classify(traversal).readOnly === 'yes')
      .map(({ file, line, scenario }) => `${file}:${line} ${scenario}`);
    expect(wrong).toEqual([]);
  });

  it('keeps only exceptions that are still read-only graph checks', () => {
    for (const exception of READ_ONLY_GRAPH_CHECKS) {
      const found = traversals.filter(
        t => t.file === exception.file && t.scenario === exception.scenario
      );
      expect(found).not.toEqual([]);
      for (const t of found) {
        expect(checksGraph(t.file, t.line)).toBe(true);
        expect(classify(t.traversal).readOnly).toBe('yes');
      }
    }
  });
});
