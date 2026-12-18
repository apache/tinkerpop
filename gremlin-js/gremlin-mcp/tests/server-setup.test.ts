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
import type { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { AppConfig } from '../src/config.js';
import { TOOL_GROUPS, type ToolGroup } from '../src/constants.js';
import type { DocsStore } from '../src/docs/store.js';
import { createMcpServer } from '../src/server-setup.js';
import {
  connectClient,
  emptyDocsStore,
  fixtureDocsStore,
  stubRuntime,
  testConfig,
} from './server-fixtures.js';

const ALL_TOOLS = [
  'format_gremlin_query',
  'get_graph_schema',
  'get_graph_status',
  'get_gremlin_doc_page',
  'refresh_schema_cache',
  'run_gremlin_query',
  'search_gremlin_docs',
  'translate_gremlin_query',
  'validate_gremlin_query',
];

describe('createMcpServer', () => {
  let docs: DocsStore;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    ({ store: docs, cleanup } = await fixtureDocsStore());
  });

  afterAll(async () => {
    await cleanup();
  });

  it('registers all nine tools with an endpoint and docs', async () => {
    const { server, registered } = createMcpServer(
      testConfig({ endpoint: true }),
      stubRuntime(),
      docs
    );
    const client: Client = await connectClient(server);
    try {
      const { tools } = await client.listTools();
      expect(tools.map(t => t.name).sort()).toEqual(ALL_TOOLS);
      expect([...registered].sort()).toEqual(ALL_TOOLS);
      expect(client.getInstructions()).toBeUndefined();
    } finally {
      await client.close();
    }
  });

  it('registers only translation, formatting and validation offline without docs', async () => {
    const { server, registered } = createMcpServer(
      testConfig({ endpoint: false }),
      stubRuntime(),
      emptyDocsStore
    );
    const client: Client = await connectClient(server);
    try {
      const { tools } = await client.listTools();
      const expected = [
        'format_gremlin_query',
        'translate_gremlin_query',
        'validate_gremlin_query',
      ];
      expect(tools.map(t => t.name).sort()).toEqual(expected);
      expect([...registered].sort()).toEqual(expected);
      expect(client.getInstructions()).toBeUndefined();
    } finally {
      await client.close();
    }
  });

  it.each(Object.keys(TOOL_GROUPS) as ToolGroup[])(
    'registers exactly the tools of the %s group when it is selected alone',
    async group => {
      const { server, registered } = createMcpServer(
        testConfig({ endpoint: true, groups: [group] }),
        stubRuntime(),
        docs
      );
      const client: Client = await connectClient(server);
      try {
        const { tools } = await client.listTools();
        const expected = [...TOOL_GROUPS[group]].sort();
        expect(tools.map(t => t.name).sort()).toEqual(expected);
        expect([...registered].sort()).toEqual(expected);
      } finally {
        await client.close();
      }
    }
  );

  it('registers no tool for the query group alone without an endpoint, and still starts', async () => {
    const { server, registered } = createMcpServer(
      testConfig({ endpoint: false, groups: ['query'] }),
      stubRuntime(),
      docs
    );
    expect([...registered]).toEqual([]);
    const client: Client = await connectClient(server);
    try {
      expect(client.getServerCapabilities()?.tools).toBeUndefined();
    } finally {
      await client.close();
    }
  });

  it('registers every tool when GREMLIN_MCP_TOOLS is unset', async () => {
    const originalEnv = process.env;
    process.env = { ...originalEnv, GREMLIN_MCP_ENDPOINT: 'localhost:8182/g' };
    delete process.env.GREMLIN_MCP_TOOLS;
    try {
      const config = await Effect.runPromise(AppConfig);
      const { server, registered } = createMcpServer(config, stubRuntime(), docs);
      const client: Client = await connectClient(server);
      try {
        const { tools } = await client.listTools();
        expect(tools.map(t => t.name).sort()).toEqual(ALL_TOOLS);
        expect([...registered].sort()).toEqual(ALL_TOOLS);
      } finally {
        await client.close();
      }
    } finally {
      process.env = originalEnv;
    }
  });
});
