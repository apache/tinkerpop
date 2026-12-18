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

const GET_GRAPH_SCHEMA =
  "Get the graph's schema: vertex and edge labels, their property keys, and which vertex labels each edge " +
  'label connects. Call it before writing a query for a graph whose schema you have not read in this ' +
  'conversation, even if its names look familiar. Cached for 5 minutes; call refresh_schema_cache after the ' +
  'graph changes.';

const RUN_WITH_VALIDATE =
  'Execute a Gremlin traversal query against the graph database. To test a draft before you answer, run it ' +
  'only when validate_gremlin_query returned result "no_problems_found" and read_only "yes", or run the ' +
  'confirm query of one of its unverified entries; never run a query that adds, changes or drops data just ' +
  'to test it.';

const RUN_WITHOUT_VALIDATE =
  'Execute a Gremlin traversal query against the graph database. Never run a query that adds, changes or ' +
  'drops data just to test it.';

const SEARCH_GREMLIN_DOCS =
  'Search the TinkerPop reference documentation and Gremlin Semantics for a specific TinkerPop version. Use ' +
  'it before you write a closure or lambda, which gremlin-lang does not accept: newer versions of Gremlin ' +
  'added steps for many such jobs, for example concat(), substring() and dateDiff(). Returns matching pages ' +
  'with a summary and snippet, and for large pages the ' +
  'best-matching section. Read a page or section with get_gremlin_doc_page.';

const VALIDATE_DEFINITIONS =
  'The result is problems_found when the query has a syntax error or names a label or key the schema proves ' +
  'wrong. It is unverified when no problem was found but something could not be checked, as the unverified ' +
  'list says. It is no_problems_found when the syntax and every label and key were checked and nothing is ' +
  'unverified. read_only says whether every step only reads (yes, no or unknown). Line and column are 1-based.';

const VALIDATE_ONLINE_OPENING =
  'Check a Gremlin query without running it, before you run it or answer with it. Parses it with the Gremlin ' +
  'grammar and checks its vertex labels, edge labels and property keys against the graph schema, with near ' +
  'matches for unknown names. Labels are checked against the full label list; property keys against keys ' +
  'sampled from up to 100 elements per label, so a key missing from the sample is unverified, with a ' +
  'read-only query that confirms it.';

const VALIDATE_WITH_SCHEMA_TOOL =
  VALIDATE_ONLINE_OPENING +
  ' ' +
  VALIDATE_DEFINITIONS +
  ' Fetches the schema as get_graph_schema does when it is not cached; if the graph changed since, call ' +
  'refresh_schema_cache first.';

const VALIDATE_WITHOUT_SCHEMA_TOOL =
  VALIDATE_ONLINE_OPENING +
  ' ' +
  VALIDATE_DEFINITIONS +
  " Reads the graph's schema when it is not cached and keeps it for 5 minutes.";

const VALIDATE_OFFLINE =
  'Check a Gremlin query without running it, before you answer with it. Parses it with the Gremlin grammar ' +
  'and reports syntax errors. No graph is configured, so labels, property keys and value types are ' +
  'unverified. ' +
  VALIDATE_DEFINITIONS;

describe('tool descriptions', () => {
  let docs: DocsStore;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    ({ store: docs, cleanup } = await fixtureDocsStore());
  });

  afterAll(async () => {
    await cleanup();
  });

  const descriptionsFor = async (
    groups: readonly ToolGroup[] | undefined,
    endpoint: boolean
  ): Promise<Map<string, string | undefined>> => {
    const { server } = createMcpServer(
      testConfig({ endpoint, groups }),
      stubRuntime(),
      groups === undefined || groups.includes('docs') ? docs : emptyDocsStore
    );
    const client = await connectClient(server);
    try {
      const { tools } = await client.listTools();
      return new Map(tools.map(tool => [tool.name, tool.description]));
    } finally {
      await client.close();
    }
  };

  it('describes get_graph_schema, run_gremlin_query and search_gremlin_docs with every group', async () => {
    const descriptions = await descriptionsFor(undefined, true);
    expect(descriptions.get('get_graph_schema')).toBe(GET_GRAPH_SCHEMA);
    expect(descriptions.get('run_gremlin_query')).toBe(RUN_WITH_VALIDATE);
    expect(descriptions.get('search_gremlin_docs')).toBe(SEARCH_GREMLIN_DOCS);
  });

  it('names the result values that allow a test run when validate_gremlin_query is registered', async () => {
    const description = (await descriptionsFor(['query', 'validate'], true)).get(
      'run_gremlin_query'
    );
    expect(description).toBe(RUN_WITH_VALIDATE);
    expect(description).toContain('result "no_problems_found"');
    expect(description).toContain('read_only "yes"');
  });

  it('describes run_gremlin_query without validate_gremlin_query', async () => {
    const descriptions = await descriptionsFor(['query', 'schema'], true);
    expect(descriptions.get('run_gremlin_query')).toBe(RUN_WITHOUT_VALIDATE);
    expect(descriptions.get('get_graph_schema')).toBe(GET_GRAPH_SCHEMA);
  });

  it('describes search_gremlin_docs offline', async () => {
    expect((await descriptionsFor(['docs'], false)).get('search_gremlin_docs')).toBe(
      SEARCH_GREMLIN_DOCS
    );
  });

  it.each([
    { groups: undefined, endpoint: true, expected: VALIDATE_WITH_SCHEMA_TOOL },
    {
      groups: ['validate', 'query'] as ToolGroup[],
      endpoint: true,
      expected: VALIDATE_WITHOUT_SCHEMA_TOOL,
    },
    { groups: undefined, endpoint: false, expected: VALIDATE_OFFLINE },
  ])(
    'describes validate_gremlin_query (groups $groups, endpoint $endpoint)',
    async ({ groups, endpoint, expected }) => {
      expect((await descriptionsFor(groups, endpoint)).get('validate_gremlin_query')).toBe(
        expected
      );
    }
  );
});
