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
 * @fileoverview Tests which queries run_gremlin_query accepts: like the grammar, it skips whitespace and line
 * comments before the traversal source.
 */

import { describe, it, expect } from '@jest/globals';
import { Effect } from 'effect';
import { createMcpServer } from '../src/server-setup.js';
import { connectClient, emptyDocsStore, stubRuntime, testConfig } from './server-fixtures.js';

const run = async (query: string): Promise<{ isError: unknown; text: string; sent: string[] }> => {
  const sent: string[] = [];
  const { server } = createMcpServer(
    testConfig({ endpoint: true, groups: ['query'] }),
    stubRuntime({
      executeQuery: (q: string) => {
        sent.push(q);
        return Effect.succeed({ results: [1], message: 'Query executed successfully' });
      },
    }),
    emptyDocsStore
  );
  const client = await connectClient(server);
  try {
    const response = await client.callTool({ name: 'run_gremlin_query', arguments: { query } });
    const content = response.content as { type: string; text: string }[];
    return { isError: response.isError, text: content[0]!.text, sent };
  } finally {
    await client.close();
  }
};

describe('run_gremlin_query input', () => {
  it.each([
    'g.V().count()',
    '  \n g.V().count()',
    '// count them\ng.V().count()',
    '// a\n  // b\r\ng.V()',
  ])('runs %j unchanged', async query => {
    const { isError, sent } = await run(query);
    expect(isError).toBeFalsy();
    expect(sent).toEqual([query]);
  });

  it.each(['V().count()', '// g.V()', '/* c */ g.V()', 'g'])('rejects %j', async query => {
    const { isError, text, sent } = await run(query);
    expect(isError).toBe(true);
    expect(text).toContain('The Gremlin query must start with "g."');
    expect(sent).toEqual([]);
  });
});
