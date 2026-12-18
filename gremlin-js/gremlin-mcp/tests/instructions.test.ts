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

import { afterAll, beforeAll, describe, it, expect } from '@jest/globals';
import type { ToolGroup } from '../src/constants.js';
import type { DocsStore } from '../src/docs/store.js';
import { createMcpServer } from '../src/server-setup.js';
import {
  connectClient,
  emptyDocsStore,
  fixtureDocsStore,
  stubRuntime,
  testConfig,
} from './server-fixtures.js';

// A literal copy of the instructions sent with every tool registered, so that any edit to the text fails here.
const REFERENCE = [
  'When you write a Gremlin query:',
  "1. Read the graph's schema with get_graph_schema, unless you have already read it in this conversation. Do it even when the graph looks familiar: its labels and property keys may differ from a graph you know.",
  '2. Write a draft that uses only labels and property keys you know the graph has. Never use closures or lambdas: gremlin-lang does not accept them.',
  '3. Check the draft with validate_gremlin_query before you use it. The check does not run the query. It reports syntax errors and, when a graph is configured, labels and property keys the schema does not have or could not confirm, with near matches. Fix what it reports and check again. A result of "unverified" means some items could not be checked: go through its unverified list before you rely on the draft.',
  '4. If you think you need a closure or lambda, search the docs with search_gremlin_docs for a step that does the job before you write the query. Newer versions of Gremlin added steps you may not know, for example concat(), substring() and dateDiff().',
  '5. To see what the draft returns, run it with run_gremlin_query only when validate_gremlin_query returned result "no_problems_found" and read_only "yes". You may also run the confirm query of an unverified entry.',
  '6. Never run a query that adds, changes or drops data just to test it.',
].join('\n');

const instructionsFor = async (
  groups: readonly ToolGroup[] | undefined,
  endpoint: boolean,
  docs: DocsStore
): Promise<string | undefined> => {
  const { server } = createMcpServer(testConfig({ endpoint, groups }), stubRuntime(), docs);
  const client = await connectClient(server);
  try {
    return client.getInstructions();
  } finally {
    await client.close();
  }
};

describe('server instructions', () => {
  let docs: DocsStore;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    ({ store: docs, cleanup } = await fixtureDocsStore());
  });

  afterAll(async () => {
    await cleanup();
  });

  it('sends the reference workflow with every group, an endpoint and docs', async () => {
    expect(await instructionsFor(undefined, true, docs)).toBe(REFERENCE);
  });

  it('keeps the schema, draft and no-writes steps for query and schema without docs', async () => {
    expect(await instructionsFor(['query', 'schema'], true, emptyDocsStore)).toBe(
      [
        'When you write a Gremlin query:',
        "1. Read the graph's schema with get_graph_schema, unless you have already read it in this conversation. Do it even when the graph looks familiar: its labels and property keys may differ from a graph you know.",
        '2. Write a draft that uses only labels and property keys you know the graph has. Never use closures or lambdas: gremlin-lang does not accept them.',
        '3. Never run a query that adds, changes or drops data just to test it.',
      ].join('\n')
    );
  });

  it('keeps the draft, check and look-up steps for validate, docs and translate offline', async () => {
    expect(await instructionsFor(['validate', 'docs', 'translate'], false, docs)).toBe(
      [
        'When you write a Gremlin query:',
        '1. Write a draft that uses only labels and property keys you know the graph has. Never use closures or lambdas: gremlin-lang does not accept them.',
        '2. Check the draft with validate_gremlin_query before you use it. The check does not run the query. It reports syntax errors and, when a graph is configured, labels and property keys the schema does not have or could not confirm, with near matches. Fix what it reports and check again. A result of "unverified" means some items could not be checked: go through its unverified list before you rely on the draft.',
        '3. If you think you need a closure or lambda, search the docs with search_gremlin_docs for a step that does the job before you write the query. Newer versions of Gremlin added steps you may not know, for example concat(), substring() and dateDiff().',
      ].join('\n')
    );
  });

  it('sends no instructions for translate alone', async () => {
    expect(await instructionsFor(['translate'], true, docs)).toBeUndefined();
  });

  it('keeps the draft and look-up steps for docs alone', async () => {
    expect(await instructionsFor(['docs'], true, docs)).toBe(
      [
        'When you write a Gremlin query:',
        '1. Write a draft that uses only labels and property keys you know the graph has. Never use closures or lambdas: gremlin-lang does not accept them.',
        '2. If you think you need a closure or lambda, search the docs with search_gremlin_docs for a step that does the job before you write the query. Newer versions of Gremlin added steps you may not know, for example concat(), substring() and dateDiff().',
      ].join('\n')
    );
  });
});
