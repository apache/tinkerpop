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
 * @fileoverview Builds the MCP server with its tools and resources.
 *
 * Kept apart from server.ts, and free of import.meta in its import chain, so that tests can build the same
 * server the executable runs.
 */

import { Option, type Runtime } from 'effect';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';

import type { AppConfigType } from './config.js';
import { TOOL_NAMES } from './constants.js';
import type { GremlinService } from './gremlin/service.js';
import { registerEffectToolHandlers } from './handlers/tools.js';
import { registerEffectResourceHandlers } from './handlers/resources.js';
import type { DocsStore } from './docs/store.js';
import { registerDocsTools } from './docs/tools.js';

/**
 * Lists the tools the server registers.
 *
 * @param config - Application configuration
 * @param docsAvailable - Whether the docs store holds at least one version
 * @returns The names of the registered tools
 */
export function registeredTools(
  config: AppConfigType,
  docsAvailable: boolean
): ReadonlySet<string> {
  const registered = new Set<string>();
  if (Option.isSome(config.gremlin.endpoint)) {
    registered.add(TOOL_NAMES.GET_GRAPH_STATUS);
    registered.add(TOOL_NAMES.GET_GRAPH_SCHEMA);
    registered.add(TOOL_NAMES.REFRESH_SCHEMA_CACHE);
    registered.add(TOOL_NAMES.RUN_GREMLIN_QUERY);
  }
  registered.add(TOOL_NAMES.TRANSLATE_GREMLIN_QUERY);
  registered.add(TOOL_NAMES.FORMAT_GREMLIN_QUERY);
  registered.add(TOOL_NAMES.VALIDATE_GREMLIN_QUERY);
  if (docsAvailable) {
    registered.add(TOOL_NAMES.SEARCH_GREMLIN_DOCS);
    registered.add(TOOL_NAMES.GET_GREMLIN_DOC_PAGE);
  }
  return registered;
}

/**
 * Creates the MCP server and registers its tools and resources.
 *
 * @param config - Application configuration
 * @param runtime - Effect runtime with the Gremlin service
 * @param docs - The docs store; docs tools are registered only when it holds a version
 * @returns The server and the names of the tools it registered
 */
export function createMcpServer(
  config: AppConfigType,
  runtime: Runtime.Runtime<GremlinService>,
  docs: DocsStore
): { server: McpServer; registered: ReadonlySet<string> } {
  const server = new McpServer({
    name: config.server.name,
    version: config.server.version,
  });

  const registered = registeredTools(config, docs.versions.size > 0);
  registerEffectToolHandlers(server, runtime, config, registered);
  registerEffectResourceHandlers(server, runtime, config);
  registerDocsTools(server, docs);

  return { server, registered };
}
