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
import { TOOL_GROUPS, TOOL_NAMES } from './constants.js';
import type { GremlinService } from './gremlin/service.js';
import { registerEffectToolHandlers } from './handlers/tools.js';
import { registerEffectResourceHandlers } from './handlers/resources.js';
import type { DocsStore } from './docs/store.js';
import { registerDocsTools } from './docs/tools.js';
import { buildServerInstructions } from './instructions.js';

/**
 * Lists the tools the server registers: the tools of each group selected with GREMLIN_MCP_TOOLS, without the
 * query and schema tools when no endpoint is configured and without the docs tools when no docs are available.
 *
 * @param config - Application configuration
 * @param docsAvailable - Whether the docs store holds at least one version
 * @returns The names of the registered tools
 */
export function registeredTools(
  config: AppConfigType,
  docsAvailable: boolean
): ReadonlySet<string> {
  const endpoint = Option.isSome(config.gremlin.endpoint);
  const registered = new Set<string>();
  for (const group of config.tools.groups) {
    if ((group === 'query' || group === 'schema') && !endpoint) continue;
    if (group === 'docs' && !docsAvailable) continue;
    for (const tool of TOOL_GROUPS[group]) registered.add(tool);
  }
  return registered;
}

/** A message the server logs at startup about which tools it registered. */
export interface RegistrationNotice {
  readonly level: 'info' | 'warning';
  readonly message: string;
}

/**
 * Explains which tools the server registered and why selected groups were left out: a warning when a group
 * GREMLIN_MCP_TOOLS names explicitly cannot be registered or when no tool is registered, information otherwise.
 *
 * @param config - Application configuration
 * @param registered - The names of the registered tools
 * @param docsVersions - The docs versions available to the docs tools
 * @returns The notices, in the order they are logged
 */
export function registrationNotices(
  config: AppConfigType,
  registered: ReadonlySet<string>,
  docsVersions: readonly string[]
): RegistrationNotice[] {
  const notices: RegistrationNotice[] = [];
  const { groups, selected } = config.tools;

  const graphGroups = (['query', 'schema'] as const).filter(group => groups.has(group));
  if (!Option.isSome(config.gremlin.endpoint) && graphGroups.length > 0) {
    const tools = graphGroups.flatMap(group => TOOL_GROUPS[group]).join(', ');
    notices.push(
      selected
        ? {
            level: 'warning',
            message:
              `GREMLIN_MCP_TOOLS selects ${graphGroups.join(' and ')}, but GREMLIN_MCP_ENDPOINT is not set, ` +
              `so ${tools} are not registered`,
          }
        : {
            level: 'info',
            message: `GREMLIN_MCP_ENDPOINT is not set, so ${tools} are not registered`,
          }
    );
  }

  if (registered.has(TOOL_NAMES.SEARCH_GREMLIN_DOCS)) {
    notices.push({
      level: 'info',
      message: `📚 Docs tools registered: ${docsVersions.join(', ')}`,
    });
  } else if (groups.has('docs')) {
    notices.push({
      level: 'warning',
      message:
        'No TinkerPop docs available; docs tools are not registered. Add a version with: gremlin-mcp docs install <version>',
    });
  } else {
    notices.push({
      level: 'info',
      message: 'Docs tools not registered: the docs group is not selected in GREMLIN_MCP_TOOLS',
    });
  }

  notices.push(
    registered.size === 0
      ? {
          level: 'warning',
          message:
            'No tools are registered; check GREMLIN_MCP_TOOLS, GREMLIN_MCP_ENDPOINT and the installed docs',
        }
      : { level: 'info', message: `Tools registered: ${[...registered].join(', ')}` }
  );
  return notices;
}

/**
 * Creates the MCP server with the instructions for its registered tools, and registers its tools and resources.
 *
 * @param config - Application configuration
 * @param runtime - Effect runtime with the Gremlin service
 * @param docs - The docs store; docs tools are registered only when it holds a version and the docs group is
 *   selected
 * @returns The server and the names of the tools it registered
 */
export function createMcpServer(
  config: AppConfigType,
  runtime: Runtime.Runtime<GremlinService>,
  docs: DocsStore
): { server: McpServer; registered: ReadonlySet<string> } {
  const registered = registeredTools(config, docs.versions.size > 0);
  const instructions = buildServerInstructions(registered);
  const server = new McpServer(
    {
      name: config.server.name,
      version: config.server.version,
    },
    instructions === undefined ? undefined : { instructions }
  );

  registerEffectToolHandlers(server, runtime, config, registered);
  registerEffectResourceHandlers(server, runtime, config);
  registerDocsTools(server, docs, registered);

  return { server, registered };
}
