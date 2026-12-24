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
 * @fileoverview Checks that the validator's walk handles every step of Gremlin.g4 that takes a
 * string, a literal, a map, a predicate or a variable, so a step added to the grammar cannot leave
 * its names unclassified without a test failing.
 */

import { describe, it, expect } from '@jest/globals';
import { readFileSync } from 'fs';
import path from 'path';
import { grammarPath } from './repo-files.js';

/** Rules whose arguments can hold a name or a value the walk must classify. */
const STRING_BEARING =
  /\b(?:stringLiteral|stringNullableLiteral|stringArgument|stringNullableArgument|genericLiteral|genericArgument)(?:Varargs)?\b|\bgenericMap\w*|\btraversalPredicate\b|\bvariable\b/;

const STEP_RULE = /^traversal(?:Method|SourceSpawnMethod|SourceSelfMethod)_/;

/** Splits a rule body into its top-level alternatives. */
function alternatives(body: string): string[] {
  const result: string[] = [];
  let depth = 0;
  let current = '';
  for (const ch of body) {
    if (ch === '(') {
      depth++;
    } else if (ch === ')') {
      depth--;
    }
    if (ch === '|' && depth === 0) {
      result.push(current);
      current = '';
    } else {
      current += ch;
    }
  }
  result.push(current);
  return result;
}

function contextClass(name: string): string {
  return `${name[0].toUpperCase()}${name.slice(1)}Context`;
}

/**
 * The context class of every step alternative (its `#label`, or the rule name when the rule has no
 * labels) whose body mentions a string-bearing rule.
 */
function stringBearingStepContexts(): string[] {
  const grammar = readFileSync(grammarPath(), 'utf8')
    .replace(/\/\*[\s\S]*?\*\//g, '')
    .replace(/\/\/.*$/gm, '');
  const contexts = new Set<string>();
  for (const [, rule, body] of grammar.matchAll(/^([a-z]\w*)\s*:([\s\S]*?);\s*$/gm)) {
    if (!STEP_RULE.test(rule)) {
      continue;
    }
    for (const alternative of alternatives(body)) {
      const label = /#\s*(\w+)\s*$/.exec(alternative.trim());
      const elements = label ? alternative.slice(0, alternative.lastIndexOf('#')) : alternative;
      if (STRING_BEARING.test(elements)) {
        contexts.add(contextClass(label ? label[1] : rule));
      }
    }
  }
  return [...contexts].sort();
}

/**
 * The context classes the walk's tables and step rules are keyed by: every quoted context class
 * name in its source.
 */
function walkContexts(): Set<string> {
  const source = readFileSync(path.resolve(process.cwd(), 'src/validation/walk.ts'), 'utf8');
  return new Set([...source.matchAll(/'(\w+Context)'/g)].map(match => match[1]));
}

describe('grammar coverage of the walk', () => {
  const contexts = stringBearingStepContexts();

  it('finds the string-bearing steps of the grammar', () => {
    expect(contexts).toEqual(
      expect.arrayContaining([
        'TraversalMethod_has_StringContext',
        'TraversalMethod_hasLabel_String_StringContext',
        'TraversalMethod_valuesContext',
        'TraversalMethod_mergeV_MapContext',
        'TraversalSourceSpawnMethod_VContext',
        'TraversalSourceSelfMethod_withSideEffectContext',
      ])
    );
    expect(contexts).not.toContain('TraversalMethod_outVContext');
  });

  it('handles every string-bearing step', () => {
    const handled = walkContexts();
    expect(contexts.filter(context => !handled.has(context))).toEqual([]);
  });
});
