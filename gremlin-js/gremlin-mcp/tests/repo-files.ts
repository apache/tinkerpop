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
 * @fileoverview Locates repository files that gremlin-mcp tests read (the Gremlin grammar and the
 * Gherkin feature files), resolved from the gremlin-mcp module directory jest runs in.
 */

import { existsSync, readdirSync, readFileSync } from 'fs';
import path from 'path';

function existing(file: string, what: string): string {
  if (!existsSync(file)) {
    throw new Error(`${what} not found at ${file}; run the tests from gremlin-js/gremlin-mcp`);
  }
  return file;
}

/** The path of Gremlin.g4. */
export function grammarPath(): string {
  return existing(
    path.resolve(process.cwd(), '../../gremlin-language/src/main/antlr4/Gremlin.g4'),
    'Gremlin.g4'
  );
}

/** The directory holding the Gherkin feature files of gremlin-test. */
export function featuresDir(): string {
  return existing(
    path.resolve(
      process.cwd(),
      '../../gremlin-test/src/main/resources/org/apache/tinkerpop/gremlin/test/features'
    ),
    'The feature files directory'
  );
}

/** One traversal of a feature file. */
export interface FeatureTraversal {
  /** The feature file, relative to featuresDir(). */
  readonly file: string;
  /** The name of the scenario holding the traversal. */
  readonly scenario: string;
  /** The 1-based line of the traversal's first line in the feature file. */
  readonly line: number;
  readonly traversal: string;
}

const TRAVERSAL = /the traversal of\s*\n\s*"""\n([\s\S]*?)\n\s*"""/g;
const SCENARIO = /^\s*Scenario(?: Outline)?:\s*(.*?)\s*$/gm;

function featureFiles(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true })
    .flatMap(entry => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        return featureFiles(full);
      }
      return entry.name.endsWith('.feature') ? [full] : [];
    })
    .sort();
}

function lineAt(text: string, offset: number): number {
  let line = 1;
  for (let i = 0; i < offset; i++) {
    if (text.charCodeAt(i) === 10) {
      line++;
    }
  }
  return line;
}

/** Every traversal of the feature files, in file order. */
export function featureTraversals(): FeatureTraversal[] {
  const dir = featuresDir();
  const result: FeatureTraversal[] = [];
  for (const full of featureFiles(dir)) {
    const text = readFileSync(full, 'utf8');
    const scenarios = [...text.matchAll(SCENARIO)].map(match => ({
      offset: match.index,
      name: match[1],
    }));
    for (const match of text.matchAll(TRAVERSAL)) {
      const start = match.index + match[0].indexOf(match[1]);
      const scenario = scenarios.filter(s => s.offset < match.index).pop();
      result.push({
        file: path.relative(dir, full),
        scenario: scenario?.name ?? '',
        line: lineAt(text, start),
        traversal: match[1],
      });
    }
  }
  return result;
}
