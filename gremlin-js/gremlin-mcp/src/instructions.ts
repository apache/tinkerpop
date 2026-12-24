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
 * @fileoverview The server instructions: one reference workflow for writing a Gremlin query, and the text sent
 * for a given set of registered tools, which is the reference with the steps of unregistered tools removed.
 *
 * Free of import.meta in its import chain, so that tests can build the same server the executable runs.
 */

import { TOOL_NAMES } from './constants.js';

/** The instructions sent when every tool is registered. Every other text is derived from it by removing steps. */
export const REFERENCE_INSTRUCTIONS = [
  'When you write a Gremlin query:',
  "1. Read the graph's schema with get_graph_schema, unless you have already read it in this conversation. Do it even when the graph looks familiar: its labels and property keys may differ from a graph you know.",
  '2. Write a draft that uses only labels and property keys you know the graph has. Never use closures or lambdas: gremlin-lang does not accept them.',
  '3. Check the draft with validate_gremlin_query before you use it. The check does not run the query. It reports syntax errors and, when a graph is configured, labels and property keys the schema does not have or could not confirm, with near matches. Fix what it reports and check again. A result of "unverified" means some items could not be checked: go through its unverified list before you rely on the draft.',
  '4. If you think you need a closure or lambda, search the docs with search_gremlin_docs for a step that does the job before you write the query. Newer versions of Gremlin added steps you may not know, for example concat(), substring() and dateDiff().',
  '5. To see what the draft returns, run it with run_gremlin_query only when validate_gremlin_query returned result "no_problems_found" and read_only "yes". You may also run the confirm query of an unverified entry.',
  '6. Never run a query that adds, changes or drops data just to test it.',
].join('\n');

/**
 * The tools each step of REFERENCE_INSTRUCTIONS needs, one entry per step in order. A step is kept when all its
 * tools are registered; a step that needs no tool is kept when at least one other step is.
 */
export const STEP_TOOLS: readonly (readonly string[])[] = [
  [TOOL_NAMES.GET_GRAPH_SCHEMA],
  [],
  [TOOL_NAMES.VALIDATE_GREMLIN_QUERY],
  [TOOL_NAMES.SEARCH_GREMLIN_DOCS],
  [TOOL_NAMES.VALIDATE_GREMLIN_QUERY, TOOL_NAMES.RUN_GREMLIN_QUERY],
  [TOOL_NAMES.RUN_GREMLIN_QUERY],
];

const [HEADER, ...NUMBERED_STEPS] = REFERENCE_INSTRUCTIONS.split('\n');
const STEPS = NUMBERED_STEPS.map(line => line.replace(/^\d+\. /, ''));

if (STEPS.length !== STEP_TOOLS.length) {
  throw new Error(
    `The server instructions have ${STEPS.length} steps but STEP_TOOLS lists ${STEP_TOOLS.length}`
  );
}

/**
 * Builds the server instructions for the registered tools: the reference header and the steps whose tools are
 * all registered, renumbered from 1. No text is added, re-worded or reordered.
 *
 * @param registered - The names of the registered tools
 * @returns The instructions, or undefined when no step that names a tool is kept
 */
export function buildServerInstructions(registered: ReadonlySet<string>): string | undefined {
  const keptSteps = STEP_TOOLS.map(tools => tools.every(tool => registered.has(tool)));
  const toolStepKept = STEP_TOOLS.some((tools, i) => tools.length > 0 && keptSteps[i]);
  if (!toolStepKept) return undefined;
  const kept = STEPS.filter((_, i) => keptSteps[i]);
  return [HEADER, ...kept.map((step, i) => `${i + 1}. ${step}`)].join('\n');
}
