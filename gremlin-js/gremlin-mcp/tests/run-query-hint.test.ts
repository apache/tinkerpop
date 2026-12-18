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
import { Effect } from 'effect';
import type { ToolGroup } from '../src/constants.js';
import type { DocsStore } from '../src/docs/store.js';
import { Errors } from '../src/errors.js';
import { createMcpServer } from '../src/server-setup.js';
import {
  connectClient,
  emptyDocsStore,
  fixtureDocsStore,
  stubRuntime,
  testConfig,
  type GremlinServiceShape,
} from './server-fixtures.js';

const HINT = 'If a step or its arguments may be wrong, look it up with search_gremlin_docs.';

// The error factory prefixes the message
const FAILURE_MESSAGE = 'Query failed: No signature of method: valueMapp()';

const failingQuery: GremlinServiceShape['executeQuery'] = () =>
  Effect.fail(Errors.query('No signature of method: valueMapp()', 'g.V().valueMapp()'));

const succeedingQuery: GremlinServiceShape['executeQuery'] = () =>
  Effect.succeed({ results: [1], message: 'Query executed successfully' });

describe('run_gremlin_query failure hint', () => {
  let docs: DocsStore;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    ({ store: docs, cleanup } = await fixtureDocsStore());
  });

  afterAll(async () => {
    await cleanup();
  });

  const runQuery = async (
    groups: readonly ToolGroup[],
    withDocs: boolean,
    executeQuery: GremlinServiceShape['executeQuery']
  ): Promise<{ isError: unknown; body: unknown }> => {
    const { server } = createMcpServer(
      testConfig({ endpoint: true, groups }),
      stubRuntime({ executeQuery }),
      withDocs ? docs : emptyDocsStore
    );
    const client = await connectClient(server);
    try {
      const response = await client.callTool({
        name: 'run_gremlin_query',
        arguments: { query: 'g.V().valueMapp()' },
      });
      const content = response.content as { type: string; text: string }[];
      return { isError: response.isError, body: JSON.parse(content[0]!.text) };
    } finally {
      await client.close();
    }
  };

  it('adds the hint to a failure response when search_gremlin_docs is registered', async () => {
    const { isError, body } = await runQuery(['query', 'docs'], true, failingQuery);
    expect(isError).toBeFalsy();
    expect(body).toEqual({
      results: [],
      message: FAILURE_MESSAGE,
      hint: HINT,
    });
  });

  it('leaves the failure response unchanged without the docs tools', async () => {
    for (const [groups, withDocs] of [
      [['query'], true],
      [['query', 'docs'], false],
    ] as [ToolGroup[], boolean][]) {
      const { isError, body } = await runQuery(groups, withDocs, failingQuery);
      expect(isError).toBeFalsy();
      expect(body).toEqual({ results: [], message: FAILURE_MESSAGE });
    }
  });

  it('never adds the hint to a successful response', async () => {
    for (const withDocs of [true, false]) {
      const { body } = await runQuery(['query', 'docs'], withDocs, succeedingQuery);
      expect(body).toEqual({ results: [1], message: 'Query executed successfully' });
    }
  });
});
