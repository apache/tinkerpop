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

import { describe, it, expect } from '@jest/globals';
import { Effect } from 'effect';
import type { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { createMcpServer } from '../src/server-setup.js';
import type { GraphSchema } from '../src/gremlin/types.js';
import { connectClient, emptyDocsStore, stubRuntime, testConfig } from './server-fixtures.js';

const TOOL = 'validate_gremlin_query';

const DEFINITIONS =
  'The result is problems_found when the query has a syntax error or names a label or key the schema proves ' +
  'wrong. It is unverified when no problem was found but something could not be checked, as the unverified ' +
  'list says. It is no_problems_found when the syntax and every label and key were checked and nothing is ' +
  'unverified. read_only says whether every step only reads (yes, no or unknown). Line and column are 1-based.';

const ONLINE_DESCRIPTION =
  'Check a Gremlin query without running it, before you run it or answer with it. Parses it with the Gremlin ' +
  'grammar and checks its vertex labels, edge labels and property keys against the graph schema, with near ' +
  'matches for unknown names. Labels are checked against the full label list; property keys against keys ' +
  'sampled from up to 100 elements per label, so a key missing from the sample is unverified, with a ' +
  'read-only query that confirms it. ' +
  DEFINITIONS +
  ' Fetches the schema as get_graph_schema does when it is not cached; if the graph changed since, call ' +
  'refresh_schema_cache first.';

const OFFLINE_DESCRIPTION =
  'Check a Gremlin query without running it, before you answer with it. Parses it with the Gremlin grammar ' +
  'and reports syntax errors. No graph is configured, so labels, property keys and value types are ' +
  'unverified. ' +
  DEFINITIONS;

const withClient = async (
  options: { endpoint: boolean; runtime?: ReturnType<typeof stubRuntime> },
  body: (client: Client) => Promise<void>
): Promise<void> => {
  const { server } = createMcpServer(
    testConfig({ endpoint: options.endpoint }),
    options.runtime ?? stubRuntime(),
    emptyDocsStore
  );
  const client = await connectClient(server);
  try {
    await body(client);
  } finally {
    await client.close();
  }
};

const textOf = (response: Awaited<ReturnType<Client['callTool']>>): string =>
  (response.content as Array<{ type: string; text: string }>)[0]!.text;

describe('validate_gremlin_query registration', () => {
  it.each([
    { endpoint: true, description: ONLINE_DESCRIPTION },
    { endpoint: false, description: OFFLINE_DESCRIPTION },
  ])(
    'is listed with its annotations and description (endpoint $endpoint)',
    async ({ endpoint, description }) => {
      await withClient({ endpoint }, async client => {
        const { tools } = await client.listTools();
        const tool = tools.find(t => t.name === TOOL);
        expect(tool).toBeDefined();
        expect(tool!.title).toBe('Validate Gremlin Query');
        expect(tool!.annotations).toEqual({
          readOnlyHint: true,
          destructiveHint: false,
          idempotentHint: true,
          openWorldHint: true,
        });
        expect(tool!.description).toBe(description);
      });
    }
  );

  it('answers a query that does not start with g with a syntax error, not a tool error', async () => {
    await withClient({ endpoint: false }, async client => {
      const response = await client.callTool({ name: TOOL, arguments: { query: 'V().out()' } });
      expect(response.isError).toBeFalsy();
      const result = JSON.parse(textOf(response));
      expect(result.result).toBe('problems_found');
      expect(result.syntax.valid).toBe(false);
      expect(result.syntax.error).toMatchObject({
        line: 1,
        column: 1,
        message: 'A query starts with the traversal source g, for example g.V().',
      });
    });
  });

  it('reports a query with more than one traversal as unverified', async () => {
    await withClient({ endpoint: false }, async client => {
      const response = await client.callTool({
        name: TOOL,
        arguments: { query: 'g.V().count()\ng.E().count()' },
      });
      const result = JSON.parse(textOf(response));
      expect(result.result).toBe('unverified');
      expect(result.syntax).toMatchObject({ valid: true, traversals: 2 });
      expect(result.unverified).toContainEqual({
        what: 'traversals',
        reason:
          'the query holds 2 traversals, and a server may return the result of the last one only',
      });
      expect(result.summary).toContain(
        'Unverified: the query holds 2 traversals, and a server may return the result of the last one only. ' +
          'Send one traversal per query.'
      );
    });
  });

  it('reports a single traversal after a line comment as no_problems_found', async () => {
    await withClient({ endpoint: false }, async client => {
      const response = await client.callTool({
        name: TOOL,
        arguments: { query: '// count them\ng.V().count()' },
      });
      const result = JSON.parse(textOf(response));
      expect(result.result).toBe('no_problems_found');
      expect(result.read_only).toBe('yes');
    });
  });

  it('answers an unexpected exception in the schema check with a tool error', async () => {
    const throwingSchema = {
      edge_patterns: [],
      get vertices(): never {
        throw new Error('injected failure');
      },
      get edges(): never {
        throw new Error('injected failure');
      },
    } as unknown as GraphSchema;
    const runtime = stubRuntime({
      getSchema: Effect.succeed(throwingSchema),
      getCachedSchema: Effect.succeed(throwingSchema),
    });
    await withClient({ endpoint: true, runtime }, async client => {
      const response = await client.callTool({
        name: TOOL,
        arguments: { query: "g.V().hasLabel('person')" },
      });
      expect(response.isError).toBe(true);
      expect(textOf(response)).toBe('validate_gremlin_query failed: injected failure');
    });
  });
});
