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
 * @fileoverview Runs the validator's parse and walk over every traversal of the Gherkin feature
 * files: each must parse with no error, and each name-bearing token must be classified exactly once
 * and be recognised by the walk.
 */

import { describe, it, expect } from '@jest/globals';
import { parseQuery } from '../src/validation/parse.js';
import { walkWithMarks } from '../src/validation/walk.js';
import { featureTraversals } from './repo-files.js';

const NOT_RECOGNISED = 'not recognised by the validator';

/** A token of a scenario the walk is known not to classify, with the reason it is reported. */
interface CorpusException {
  readonly scenario: string;
  readonly token: string;
  readonly reason: string;
}

/** Known gaps of the walk over the feature files. A gap found here is fixed in the walk instead. */
const EXCEPTIONS: readonly CorpusException[] = [];

function excepted(scenario: string, token: string, reason: string): boolean {
  return EXCEPTIONS.some(
    exception =>
      exception.scenario === scenario && exception.token === token && exception.reason === reason
  );
}

describe('feature file traversals', () => {
  const traversals = featureTraversals();

  it('finds the traversals of the feature files', () => {
    expect(traversals.length).toBeGreaterThan(1000);
  });

  it('parse with no error', () => {
    const failures = traversals
      .filter(({ traversal }) => parseQuery(traversal).errors.length > 0)
      .map(({ file, line, scenario }) => `${file}:${line} ${scenario}`);
    expect(failures).toEqual([]);
  });

  it('have every unit classified exactly once and recognised by the walk', () => {
    const problems: string[] = [];
    for (const { file, line, scenario, traversal } of traversals) {
      const parsed = parseQuery(traversal);
      if (parsed.errors.length > 0) {
        continue;
      }
      const { result, marks } = walkWithMarks(parsed);
      const report = (token: string, reason: string, position: string): void => {
        if (!excepted(scenario, token, reason)) {
          problems.push(`${file}:${line} ${scenario}: ${token} at ${position}: ${reason}`);
        }
      };
      for (const unit of marks.units) {
        const count = marks.markCount(unit.token.tokenIndex);
        if (count > 1) {
          report(
            unit.token.text,
            `marked ${count} times`,
            `${unit.token.line}:${unit.token.column}`
          );
        }
      }
      for (const entry of result.unverified) {
        if (entry.reason === NOT_RECOGNISED) {
          const unit = marks.units.find(
            u => u.token.line === entry.line && u.token.column === entry.column
          );
          report(unit?.token.text ?? entry.what, entry.reason, `${entry.line}:${entry.column}`);
        }
      }
    }
    expect(problems).toEqual([]);
  });
});
