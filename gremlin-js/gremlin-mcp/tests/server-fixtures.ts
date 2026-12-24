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
 * Test fixtures for building the MCP server with createMcpServer: a configuration with or without an endpoint, a
 * stub GremlinService and its runtime, a docs store with one version, and an in-memory client connection.
 */

import { Effect, Layer, Option, type Runtime } from 'effect';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import type { AppConfigType } from '../src/config.js';
import { TOOL_GROUPS, type ToolGroup } from '../src/constants.js';
import { GremlinService } from '../src/gremlin/service.js';
import type { GraphSchema } from '../src/gremlin/types.js';
import { loadDocsStore, type DocsStore } from '../src/docs/store.js';
import { writeFixtureVersion } from './docs-fixtures.js';

export type GremlinServiceShape = GremlinService['Type'];

/**
 * A configuration as AppConfig would load it, with or without the endpoint localhost:8182/g, and with the given
 * tool groups (every group by default). Giving groups stands for setting GREMLIN_MCP_TOOLS.
 */
export const testConfig = (options: {
  endpoint: boolean;
  groups?: readonly ToolGroup[];
}): AppConfigType =>
  ({
    gremlin: {
      endpoint: options.endpoint
        ? Option.some({ host: 'localhost', port: 8182, traversalSource: 'g' })
        : Option.none(),
      useSSL: false,
      username: Option.none(),
      password: Option.none(),
      idleTimeout: 300,
    },
    schema: {
      enumDiscoveryEnabled: true,
      enumCardinalityThreshold: 10,
      enumPropertyDenyList: [],
      includeSampleValues: false,
      maxEnumValues: 10,
      includeCounts: false,
    },
    tools: {
      groups: new Set(options.groups ?? (Object.keys(TOOL_GROUPS) as ToolGroup[])),
      selected: options.groups !== undefined,
    },
    server: {
      name: 'gremlin-mcp',
      version: 'test',
    },
    logging: {
      level: 'info',
      structured: true,
    },
  }) as unknown as AppConfigType;

/** A schema with no labels. */
export const emptySchema: GraphSchema = { vertices: [], edges: [], edge_patterns: [] };

/**
 * A GremlinService that answers without a graph: connected status, the given schema (empty by default) both fresh
 * and cached, and an empty result for every query. Each operation can be replaced per test.
 */
export const stubGremlinService = (
  overrides: Partial<GremlinServiceShape> = {}
): Layer.Layer<GremlinService> =>
  Layer.succeed(
    GremlinService,
    GremlinService.of({
      getStatus: Effect.succeed({ status: 'connected' }),
      getSchema: Effect.succeed(emptySchema),
      getCachedSchema: Effect.succeed(emptySchema),
      refreshSchemaCache: Effect.void,
      executeQuery: () => Effect.succeed({ results: [], message: 'Query executed successfully' }),
      healthCheck: Effect.succeed({ healthy: true, details: 'stub' }),
      ...overrides,
    })
  );

/** A runtime providing the stub GremlinService, as the server passes to its handlers. */
export const stubRuntime = (
  overrides: Partial<GremlinServiceShape> = {}
): Runtime.Runtime<GremlinService> =>
  Effect.runSync(
    Effect.runtime<GremlinService>().pipe(Effect.provide(stubGremlinService(overrides)))
  );

/** A docs store with no version, as when nothing is bundled or installed. */
export const emptyDocsStore: DocsStore = { versions: new Map(), problems: [] };

/** A docs store holding the fixture docs of one version, and a cleanup that removes its files. */
export const fixtureDocsStore = async (
  version = '3.8.2'
): Promise<{ store: DocsStore; cleanup: () => Promise<void> }> => {
  const root = await mkdtemp(join(tmpdir(), 'mcp-server-docs-'));
  await writeFixtureVersion(join(root, 'bundled'), version);
  const store = await loadDocsStore({
    bundledRoot: join(root, 'bundled'),
    installRoot: join(root, 'installed'),
  });
  return { store, cleanup: () => rm(root, { recursive: true, force: true }) };
};

/** Connects a client to the server over an in-memory transport. Close the client when done. */
export const connectClient = async (server: McpServer): Promise<Client> => {
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  await server.connect(serverTransport);
  const client = new Client({ name: 'test-client', version: '0' });
  await client.connect(clientTransport);
  return client;
};
