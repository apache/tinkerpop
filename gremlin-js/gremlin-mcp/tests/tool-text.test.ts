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
 * @fileoverview The texts the server sends to the model, for every combination of tool groups, with and without an
 * endpoint and docs: the instructions, the tool descriptions, the run_gremlin_query failure response and the
 * validate_gremlin_query results. Also holds the size of the default tool surface to a budget, and prints the
 * instructions of representative combinations for a reader of the test output.
 */

import { afterAll, beforeAll, describe, it, expect } from '@jest/globals';
import { Effect } from 'effect';
import { Console } from 'node:console';
import type { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { TOOL_GROUPS, TOOL_NAMES, type ToolGroup } from '../src/constants.js';
import type { DocsStore } from '../src/docs/store.js';
import { Errors } from '../src/errors.js';
import { SCHEMA_GENERATION_TIMEOUT_QUERY } from '../src/gremlin/schema-generator.js';
import type { GraphSchema } from '../src/gremlin/types.js';
import { createMcpServer } from '../src/server-setup.js';
import {
  connectClient,
  emptyDocsStore,
  fixtureDocsStore,
  stubRuntime,
  testConfig,
  type GremlinServiceShape,
} from './server-fixtures.js';
import { GENERATED_AT } from './schema-fixtures.js';

// The test setup silences the global console; the rendered instructions are written to the real output.
const output = new Console({ stdout: process.stdout, stderr: process.stderr });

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

const [REFERENCE_HEADER, ...REFERENCE_NUMBERED] = REFERENCE.split('\n');
const REFERENCE_STEPS = REFERENCE_NUMBERED.map(line => line.replace(/^\d+\. /, ''));

// The tools each reference step needs; a step that needs none is kept when another step is.
const STEP_NEEDS: readonly (readonly string[])[] = [
  ['get_graph_schema'],
  [],
  ['validate_gremlin_query'],
  ['search_gremlin_docs'],
  ['validate_gremlin_query', 'run_gremlin_query'],
  ['run_gremlin_query'],
];

/** The reference steps, by index, that the instructions keep for a registered set. */
const expectedSteps = (registered: ReadonlySet<string>): number[] => {
  const toolSteps = STEP_NEEDS.flatMap((needs, i) =>
    needs.length > 0 && needs.every(tool => registered.has(tool)) ? [i] : []
  );
  if (toolSteps.length === 0) {
    return [];
  }
  return STEP_NEEDS.flatMap((needs, i) => (needs.length === 0 || toolSteps.includes(i) ? [i] : []));
};

const GROUPS = Object.keys(TOOL_GROUPS) as ToolGroup[];
const ALL_TOOL_NAMES: ReadonlySet<string> = new Set(Object.values(TOOL_NAMES));
const MAX_TEXT_LENGTH = 2048;
const SURFACE_BUDGET_BYTES = 9216;
const GATE_RESULT = 'result "no_problems_found"';
const GATE_READ_ONLY = 'read_only "yes"';

/** Every non-empty subset of the tool groups. */
const SUBSETS: ToolGroup[][] = Array.from({ length: 2 ** GROUPS.length - 1 }, (_, i) =>
  GROUPS.filter((_, bit) => ((i + 1) >> bit) & 1)
);

const element = (label: string, keys: readonly string[]) => ({
  label,
  properties: keys.map(name => ({ name, type: ['String'] })),
});

/** A schema with more than 25 labels, so that a wrong label lists only some of those available. */
const LARGE_SCHEMA: GraphSchema = {
  vertices: [
    ...Array.from({ length: 30 }, (_, i) =>
      element(`label${String(i + 1).padStart(2, '0')}`, ['name'])
    ),
    element('employee', ['name', 'title', 'serial', 'hireDate']),
  ],
  edges: [element('reportsTo', ['since']), element('worksIn', [])],
  edge_patterns: [
    { left_vertex: 'employee', right_vertex: 'employee', relation: 'reportsTo' },
    { left_vertex: 'label01', right_vertex: 'label02', relation: 'worksIn' },
  ],
  metadata: {
    pattern_count: 2,
    optimization_settings: {
      sample_values_included: false,
      max_enum_values: 10,
      counts_included: false,
      enum_cardinality_threshold: 10,
    },
    generated_at: GENERATED_AT,
  },
};

/** Queries whose results together produce every form of summary line. */
const QUERIES: readonly string[] = [
  "g.V().hasLabel('employee').values('name')",
  'g.V(',
  'g',
  "g.V().hasLabel('labl01').has('serialNumber')",
  "g.V().hasLabel('employee').has('serialNumber')",
  "g.V().hasLabel('employee').has('colour')",
  "g.V().hasLabel('employee').valueMap().select('nmae')",
  "g.V().hasLabel('employee').properties('name').has('since')",
  "g.V().has('employee', 'name', 'Ann')",
  "g.V().hasLabel('employee').call('tinker.search')",
  "g.V().as('a').outE().as('a').select('a').hasLabel('person')",
  "g.addV('employee').property('name', 'Ann')",
];

/** A query validated twice against a failing schema generation: once failing, once remembered. */
const FAILING_SCHEMA_QUERY = "g.V().hasLabel('employee')";

const failingQuery: GremlinServiceShape['executeQuery'] = () =>
  Effect.fail(Errors.query('No signature of method: valueMapp()', 'g.V().valueMapp()'));

const failingGeneration = Effect.fail(
  Errors.query('Schema generation timed out', SCHEMA_GENERATION_TIMEOUT_QUERY)
);

/** The texts read from one server. */
interface Texts {
  registered: ReadonlySet<string>;
  instructions: string | undefined;
  tools: Awaited<ReturnType<Client['listTools']>>['tools'];
  /** Every tool description and every input field description, labelled. */
  descriptions: [string, string][];
  runFailure?: string;
  validateResults: string[];
}

const textOf = (response: Awaited<ReturnType<Client['callTool']>>): string =>
  (response.content as Array<{ type: string; text: string }>)[0]!.text;

/** The `description` values anywhere in an input schema. */
const fieldDescriptions = (node: unknown, path: string): [string, string][] => {
  if (node === null || typeof node !== 'object') {
    return [];
  }
  return Object.entries(node).flatMap(([key, value]): [string, string][] =>
    key === 'description' && typeof value === 'string'
      ? [[path, value]]
      : fieldDescriptions(value, `${path}.${key}`)
  );
};

const withServer = async <T>(
  groups: readonly ToolGroup[],
  endpoint: boolean,
  docs: DocsStore,
  overrides: Partial<GremlinServiceShape>,
  body: (client: Client, registered: ReadonlySet<string>) => Promise<T>
): Promise<T> => {
  const { server, registered } = createMcpServer(
    testConfig({ endpoint, groups }),
    stubRuntime(overrides),
    docs
  );
  const client = await connectClient(server);
  try {
    return await body(client, registered);
  } finally {
    await client.close();
  }
};

const readTexts = async (
  groups: readonly ToolGroup[],
  endpoint: boolean,
  docs: DocsStore
): Promise<Texts> => {
  const texts = await withServer(
    groups,
    endpoint,
    docs,
    {
      getSchema: Effect.succeed(LARGE_SCHEMA),
      getCachedSchema: Effect.succeed(LARGE_SCHEMA),
      executeQuery: failingQuery,
    },
    async (client, registered): Promise<Texts> => {
      const instructions = client.getInstructions();
      const { tools } = registered.size > 0 ? await client.listTools() : { tools: [] };
      const descriptions = tools.flatMap((tool): [string, string][] => [
        [`${tool.name} description`, tool.description ?? ''],
        ...fieldDescriptions(tool.inputSchema, `${tool.name} input`),
      ]);
      const runFailure = registered.has(TOOL_NAMES.RUN_GREMLIN_QUERY)
        ? textOf(
            await client.callTool({
              name: TOOL_NAMES.RUN_GREMLIN_QUERY,
              arguments: { query: 'g.V().valueMapp()' },
            })
          )
        : undefined;
      const validateResults: string[] = [];
      if (registered.has(TOOL_NAMES.VALIDATE_GREMLIN_QUERY)) {
        for (const query of QUERIES) {
          validateResults.push(
            textOf(
              await client.callTool({
                name: TOOL_NAMES.VALIDATE_GREMLIN_QUERY,
                arguments: { query },
              })
            )
          );
        }
      }
      return { registered, instructions, tools, descriptions, runFailure, validateResults };
    }
  );
  if (texts.registered.has(TOOL_NAMES.VALIDATE_GREMLIN_QUERY) && endpoint) {
    await withServer(
      groups,
      endpoint,
      docs,
      { getSchema: failingGeneration, getCachedSchema: Effect.succeed(null) },
      async client => {
        for (let call = 0; call < 2; call++) {
          texts.validateResults.push(
            textOf(
              await client.callTool({
                name: TOOL_NAMES.VALIDATE_GREMLIN_QUERY,
                arguments: { query: FAILING_SCHEMA_QUERY },
              })
            )
          );
        }
      }
    );
  }
  return texts;
};

/** The tool names a text mentions. */
const toolNamesIn = (text: string): string[] =>
  text.split(/[^A-Za-z0-9_]+/).filter(token => ALL_TOOL_NAMES.has(token));

/** What is wrong with the texts of one combination; empty when nothing is. */
const textFailures = (texts: Texts, allGroupsOnline: boolean): string[] => {
  const failures: string[] = [];
  const { registered, instructions } = texts;
  const summaries = texts.validateResults.map(
    result => (JSON.parse(result) as { summary: string }).summary
  );

  const named: [string, string][] = [
    ...(instructions === undefined ? [] : ([['instructions', instructions]] as [string, string][])),
    ...texts.descriptions,
    ...(texts.runFailure === undefined
      ? []
      : ([['run_gremlin_query failure', texts.runFailure]] as [string, string][])),
    ...texts.validateResults.map((result, i): [string, string] => [`validate result ${i}`, result]),
  ];
  for (const [label, text] of named) {
    for (const name of toolNamesIn(text)) {
      if (!registered.has(name)) {
        failures.push(`${label} names unregistered tool ${name}`);
      }
    }
  }
  const sized: [string, string][] = [
    ...named.filter(([label]) => !label.startsWith('validate result')),
    ...summaries.map((summary, i): [string, string] => [`validate summary ${i}`, summary]),
  ];
  for (const [label, text] of sized) {
    if (text.length > MAX_TEXT_LENGTH) {
      failures.push(`${label} has ${text.length} characters`);
    }
  }

  if (allGroupsOnline && instructions !== REFERENCE) {
    failures.push('instructions are not the reference text');
  }

  const expected = expectedSteps(registered);
  if (instructions === undefined) {
    if (expected.length > 0) {
      failures.push(`instructions are absent, expected steps ${expected.map(i => i + 1)}`);
    }
  } else {
    const [header, ...numbered] = instructions.split('\n');
    if (header !== REFERENCE_HEADER) {
      failures.push(`instructions start with ${JSON.stringify(header)}`);
    }
    const present: number[] = [];
    let from = 0;
    numbered.forEach((line, i) => {
      const prefix = `${i + 1}. `;
      if (!line.startsWith(prefix)) {
        failures.push(`instruction line ${i + 1} is not numbered ${i + 1}: ${line}`);
        return;
      }
      const step = line.slice(prefix.length);
      const index = REFERENCE_STEPS.indexOf(step, from);
      if (index < 0) {
        failures.push(`instruction line ${i + 1} is not a later reference step: ${step}`);
        return;
      }
      present.push(index);
      from = index + 1;
    });
    if (expected.length === 0) {
      failures.push('instructions are present though no tool step applies');
    } else if (present.join() !== expected.join()) {
      failures.push(
        `instructions keep reference steps ${present.map(i => i + 1)}, expected ${expected.map(i => i + 1)}`
      );
    }
  }

  if (
    registered.has(TOOL_NAMES.VALIDATE_GREMLIN_QUERY) &&
    registered.has(TOOL_NAMES.RUN_GREMLIN_QUERY)
  ) {
    const runDescription =
      texts.tools.find(tool => tool.name === TOOL_NAMES.RUN_GREMLIN_QUERY)?.description ?? '';
    for (const [label, text] of [
      ['instructions', instructions ?? ''],
      ['run_gremlin_query description', runDescription],
    ]) {
      for (const gate of [GATE_RESULT, GATE_READ_ONLY]) {
        if (!text!.includes(gate)) {
          failures.push(`${label} does not contain ${gate}`);
        }
      }
    }
  }
  return failures;
};

/** The summary line forms, each matched by the start of a line. */
const SUMMARY_LINE_FORMS: readonly [string, RegExp][] = [
  ['overall, problems_found', /^Problems found: \d+ problems?(, \d+ unverified)?\. /],
  ['overall, unverified', /^Unverified: no problems found, but /],
  ['overall, no_problems_found', /^No problems found: /],
  ['syntax error', /^Problem: .*\(line \d+, column \d+\)\. Fix the syntax/],
  ['no traversal', /^Problem: no traversal found\. /],
  ['label or key problem', /^Problem: .*\. Fix the name and validate again/],
  [
    'sampled-key entry, near match',
    /^Unverified: .* is not among the sampled keys of .*; near match /,
  ],
  [
    'sampled-key entry, no near match',
    /^Unverified: .* is not among the sampled keys of .*; no near match\./,
  ],
  [
    'map-key entry',
    /^Unverified: '.*' is not a property key in the schema; fine if it names a map key/,
  ],
  ['meta-property entry', /^Unverified: meta-property key '.*' is not checked; /],
  ['value types', /^Unverified: \d+ value\(s\) are not checked against property or id types; /],
  [
    'labels and keys, no endpoint',
    /^Unverified: labels and property keys were not checked: .* yourself\.$/,
  ],
  [
    'labels and keys, generation failure',
    /^Unverified: labels and property keys were not checked: .*Validate again later/,
  ],
  ['side effects', /^Unverified: the effects of .* cannot be determined statically\. /],
  ['any other entry', /^Unverified: [a-z ]+: .*\. Check it before relying on the query\.$/],
  [
    'schema, refresh_schema_cache registered',
    /^Schema: .*call refresh_schema_cache and validate again\.$/,
  ],
  ['schema, refresh_schema_cache not registered', /^Schema: .*may be up to 5 minutes old\. /],
  ['read-only, yes', /^Read-only: yes\.$/],
  ['read-only, no', /^Read-only: no \(.*\)\. /],
  ['read-only, unknown', /^Read-only: unknown \(.*\)\. /],
];

describe('texts for every combination of tool groups', () => {
  let docs: DocsStore;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    ({ store: docs, cleanup } = await fixtureDocsStore());
  });

  afterAll(async () => {
    await cleanup();
  });

  it('name only registered tools, derive the instructions from the reference and state the gate', async () => {
    const failures: string[] = [];
    const summaryLines = new Set<string>();
    let combinations = 0;
    for (const groups of SUBSETS) {
      for (const endpoint of [true, false]) {
        for (const withDocs of [true, false]) {
          combinations++;
          const texts = await readTexts(groups, endpoint, withDocs ? docs : emptyDocsStore);
          const allGroupsOnline = groups.length === GROUPS.length && endpoint && withDocs;
          const label = `${groups.join(',')} endpoint=${endpoint} docs=${withDocs}`;
          failures.push(...textFailures(texts, allGroupsOnline).map(f => `${label}: ${f}`));
          for (const result of texts.validateResults) {
            for (const line of (JSON.parse(result) as { summary: string }).summary.split('\n')) {
              summaryLines.add(line);
            }
          }
        }
      }
    }
    expect(combinations).toBe(124);
    expect(failures).toEqual([]);
    const missingForms = SUMMARY_LINE_FORMS.filter(
      ([, form]) => ![...summaryLines].some(line => form.test(line))
    ).map(([name]) => name);
    expect(missingForms).toEqual([]);
  });
});

describe('default tool surface', () => {
  let docs: DocsStore;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    ({ store: docs, cleanup } = await fixtureDocsStore());
  });

  afterAll(async () => {
    await cleanup();
  });

  it(`is at most ${SURFACE_BUDGET_BYTES} bytes with every group, an endpoint and docs`, async () => {
    const { tools, instructions } = await readTexts(GROUPS, true, docs);
    const toolsBytes = Buffer.byteLength(JSON.stringify(tools), 'utf8');
    const instructionsBytes = Buffer.byteLength(instructions ?? '', 'utf8');
    const total = toolsBytes + instructionsBytes;
    output.log(
      `Default tool surface: ${total} bytes (tools/list tools ${toolsBytes}, instructions ${instructionsBytes}), ` +
        `budget ${SURFACE_BUDGET_BYTES}`
    );
    expect(tools).toHaveLength(ALL_TOOL_NAMES.size);
    expect(total).toBeLessThanOrEqual(SURFACE_BUDGET_BYTES);
  });
});

describe('rendered instructions', () => {
  let docs: DocsStore;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    ({ store: docs, cleanup } = await fixtureDocsStore());
  });

  afterAll(async () => {
    await cleanup();
  });

  it.each([
    { groups: GROUPS, endpoint: true, withDocs: true, name: 'every group, a graph and docs' },
    { groups: ['query', 'schema'], endpoint: true, withDocs: false, name: 'query,schema' },
    {
      groups: ['query', 'schema', 'validate'],
      endpoint: true,
      withDocs: false,
      name: 'query,schema,validate',
    },
    {
      groups: ['validate', 'docs'],
      endpoint: false,
      withDocs: true,
      name: 'validate,docs offline',
    },
    { groups: ['schema', 'validate'], endpoint: true, withDocs: false, name: 'schema,validate' },
    { groups: ['query'], endpoint: true, withDocs: false, name: 'query alone' },
  ] as { groups: ToolGroup[]; endpoint: boolean; withDocs: boolean; name: string }[])(
    'prints the instructions for $name',
    async ({ groups, endpoint, withDocs, name }) => {
      const instructions = await withServer(
        groups,
        endpoint,
        withDocs ? docs : emptyDocsStore,
        {},
        async client => client.getInstructions()
      );
      output.log(`Instructions for ${name}:\n${instructions}`);
      expect(instructions).toBeDefined();
    }
  );
});
