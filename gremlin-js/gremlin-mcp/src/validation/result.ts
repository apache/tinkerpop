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
 * @fileoverview Builds the result of validate_gremlin_query: the overall result, the checks and the summary lines.
 *
 * Definite wording ("no ... in the schema", "is not a key of", "is an edge label") appears only in problems, and
 * the word "valid" only in `syntax.valid`.
 */

import { TOOL_NAMES } from '../constants.js';
import type { SyntaxErrorReport } from './messages.js';
import type { NewName, SchemaEntry, SchemaProblem } from './schema-check.js';
import type { ReadOnly } from './side-effects.js';

export type ResultKind = 'problems_found' | 'unverified' | 'no_problems_found';

export interface ValidationChecks {
  syntax: 'passed' | 'failed';
  labels_and_keys: 'passed' | 'failed' | 'partly_verified' | 'unverified' | 'none_used';
  value_types: 'unverified' | 'none_used';
}

export interface SyntaxReport {
  valid: boolean;
  traversals: number;
  error?: SyntaxErrorReport;
  more_errors?: true;
  note?: string;
}

/** The `schema` field of the result. */
export type SchemaReport = { used: true; generated_at?: string } | { used: false; reason: string };

/** Why the schema was not used; decides the action of the labels-and-property-keys line. */
export type SchemaNotUsedCause =
  'no_endpoint' | 'unreachable' | 'generation_failed' | 'syntax_invalid' | 'no_references';

/** How the schema took part in a validation. */
export type SchemaUse =
  | { used: true; generated_at?: string }
  | { used: false; reason: string; cause: SchemaNotUsedCause };

export interface NoTraversalProblem {
  problem: 'no_traversal';
  message: string;
}

export type Problem = SchemaProblem | NoTraversalProblem;

export interface ValidationResult {
  result: ResultKind;
  summary: string;
  checks: ValidationChecks;
  syntax: SyntaxReport;
  schema: SchemaReport;
  problems?: Problem[];
  unverified?: SchemaEntry[];
  new_names?: NewName[];
  read_only?: ReadOnly;
  known_mutating_steps?: string[];
  steps_with_unknown_effects?: string[];
}

/** The side effects of a query whose syntax is valid. */
export interface SideEffectsReport {
  readOnly: ReadOnly;
  mutating: readonly string[];
  /** The steps with unknown effects followed by the steps in no set of the table. */
  unknown: readonly string[];
}

/** Everything the result is built from. */
export interface ResultInput {
  syntax: SyntaxReport;
  schema: SchemaUse;
  /** Whether the walk produced at least one look-up or new-name reference. */
  hasReferences: boolean;
  problems: readonly Problem[];
  /** Every unverified entry, in the order they are reported. */
  unverified: readonly SchemaEntry[];
  newNames: readonly NewName[];
  registeredTools: ReadonlySet<string>;
  /** Present exactly when the syntax is valid. */
  sideEffects?: SideEffectsReport;
}

export const NO_TRAVERSAL: NoTraversalProblem = {
  problem: 'no_traversal',
  message: 'No traversal found.',
};

/** The `what` of the entry added when labels and property keys could not be checked. */
export const LABELS_AND_KEYS = 'labels and property keys';
const VALUE_TYPES = 'value types';
const SIDE_EFFECTS = 'side effects';
const TRAVERSALS = 'traversals';

/** Unverified entries that concern no single name. */
const NOT_ABOUT_A_NAME = new Set([LABELS_AND_KEYS, VALUE_TYPES, SIDE_EFFECTS, TRAVERSALS]);

/** The unverified entry for steps whose effects cannot be determined statically. */
export function sideEffectsEntry(steps: readonly string[]): SchemaEntry {
  return {
    what: SIDE_EFFECTS,
    reason: `the effects of ${steps.join(', ')} cannot be determined statically`,
  };
}

/** The unverified entry for a query that holds more than one traversal. */
export function traversalsEntry(traversals: number): SchemaEntry {
  return {
    what: TRAVERSALS,
    reason: `the query holds ${traversals} traversals, and a server may return the result of the last one only`,
  };
}

const MAP_KEY_REASON = 'not a property key in the schema';
const UNFIXED_LABELS_REASON = 'the confirming query may scan every';
const SUMMARY_AVAILABLE = 10;

/**
 * Decides `result` and `checks`. This is the only place that decides them.
 */
export function decide(input: ResultInput): { result: ResultKind; checks: ValidationChecks } {
  const syntax = input.syntax.valid ? 'passed' : 'failed';
  const result: ResultKind =
    syntax === 'failed' || input.problems.length > 0
      ? 'problems_found'
      : input.unverified.length === 0
        ? 'no_problems_found'
        : 'unverified';

  let labelsAndKeys: ValidationChecks['labels_and_keys'];
  if (input.problems.some(p => p.problem !== 'no_traversal')) {
    labelsAndKeys = 'failed';
  } else if (
    syntax === 'failed' ||
    (!input.schema.used && input.schema.cause !== 'no_references')
  ) {
    labelsAndKeys = 'unverified';
  } else if (!input.hasReferences) {
    labelsAndKeys = 'none_used';
  } else if (input.unverified.some(entry => !NOT_ABOUT_A_NAME.has(entry.what))) {
    labelsAndKeys = 'partly_verified';
  } else {
    labelsAndKeys = 'passed';
  }

  // Without a parse the values are not known, so they are not reported as absent.
  const valueTypes =
    syntax === 'failed' || input.unverified.some(entry => entry.what === VALUE_TYPES)
      ? 'unverified'
      : 'none_used';

  return { result, checks: { syntax, labels_and_keys: labelsAndKeys, value_types: valueTypes } };
}

const count = (n: number, noun: string) => `${n} ${noun}${n === 1 ? '' : 's'}`;

/** A near match as written in a summary line; the id and label hints are written as they are. */
function nearMatch(suggestion: string): string {
  return suggestion.startsWith('use T.') ? suggestion : `near match '${suggestion}'`;
}

function availableList(available: readonly string[], more = 0): string {
  const shown = available.slice(0, SUMMARY_AVAILABLE);
  const rest = available.length - shown.length + more;
  return rest > 0 ? `${shown.join(', ')}, and ${rest} more` : shown.join(', ');
}

function overallLine(result: ResultKind, problems: number, unverified: number): string {
  switch (result) {
    case 'problems_found':
      return (
        `Problems found: ${count(problems, 'problem')}` +
        (unverified > 0 ? `, ${unverified} unverified` : '') +
        '. Fix the problems and validate again.'
      );
    case 'unverified':
      return (
        `Unverified: no problems found, but ${count(unverified, 'item')} could not be checked. ` +
        'Review them before relying on the query.'
      );
    case 'no_problems_found':
      return (
        'No problems found: the syntax and every label and property key the query names were checked. ' +
        'Nothing to fix.'
      );
  }
}

function problemLine(problem: Problem, schema: SchemaUse, refresh: boolean): string {
  if (problem.problem === 'no_traversal') {
    return 'Problem: no traversal found. Write a traversal that starts with g.';
  }
  let line = `Problem: ${problem.message}`;
  if (problem.suggestions[0] !== undefined) {
    line += `; ${nearMatch(problem.suggestions[0])}`;
  }
  if (problem.available && problem.available.length > 0) {
    line += `; available: ${availableList(problem.available, problem.available_more)}`;
  }
  line += '. Fix the name and validate again';
  if (refresh) {
    const since =
      schema.used && schema.generated_at !== undefined
        ? schema.generated_at
        : 'the schema was cached';
    line += `; if the graph changed since ${since}, call ${TOOL_NAMES.REFRESH_SCHEMA_CACHE} first`;
  }
  return `${line}.`;
}

function sampledKeyLine(entry: SchemaEntry): string {
  const fixed = !entry.reason.includes(UNFIXED_LABELS_REASON);
  const of = fixed
    ? (entry.sampled_on ?? []).join(', ')
    : entry.as === 'vertex property key'
      ? 'any vertex label'
      : entry.as === 'edge property key'
        ? 'any edge label'
        : 'any label';
  let line = `Unverified: ${entry.as} '${entry.name}' is not among the sampled keys of ${of}`;
  if (entry.elsewhere && entry.elsewhere.length > 0) {
    line += `; sampled on ${entry.elsewhere.join(', ')}`;
  }
  const first = entry.suggestions?.[0];
  line += first !== undefined ? `; ${nearMatch(first)}` : '; no near match';
  return `${line}. To check, run ${entry.confirm}`;
}

function unverifiedLine(entry: SchemaEntry, schema: SchemaUse, refresh: boolean): string {
  if (entry.confirm !== undefined) {
    return sampledKeyLine(entry);
  }
  if (entry.as === 'property key' && entry.reason.startsWith(MAP_KEY_REASON)) {
    const first = entry.suggestions?.[0];
    return (
      `Unverified: '${entry.name}' is not a property key in the schema; ` +
      'fine if it names a map key from an earlier step' +
      (first !== undefined ? `; ${nearMatch(first)}` : '') +
      '. Check that an earlier step produces it.'
    );
  }
  if (entry.as === 'meta-property key') {
    return (
      `Unverified: meta-property key '${entry.name}' is not checked; ${entry.reason}. ` +
      'Check it against the data before relying on it.'
    );
  }
  if (entry.what === VALUE_TYPES) {
    return (
      `Unverified: ${entry.count} value(s) are not checked against property or id types; ` +
      'the schema does not record TinkerPop types. Check that each value has the type of its property or id.'
    );
  }
  if (entry.what === TRAVERSALS) {
    return `Unverified: ${entry.reason}. Send one traversal per query.`;
  }
  if (entry.what === SIDE_EFFECTS) {
    return `Unverified: ${entry.reason}. Do not run it just to test it.`;
  }
  if (entry.what === LABELS_AND_KEYS) {
    return `Unverified: labels and property keys were not checked: ${entry.reason}. ${labelsAndKeysAction(schema, entry.reason, refresh)}`;
  }
  return `Unverified: ${entry.what}: ${entry.reason}. Check it before relying on the query.`;
}

function labelsAndKeysAction(schema: SchemaUse, reason: string, refresh: boolean): string {
  const cause = schema.used ? undefined : schema.cause;
  if (cause === 'unreachable') {
    return 'Validate again when the graph is reachable.';
  }
  if (cause === 'no_endpoint') {
    return "Check them against the graph's schema yourself.";
  }
  const retry = `call ${TOOL_NAMES.REFRESH_SCHEMA_CACHE} to retry`;
  // A remembered failure already names the tool in its reason.
  return refresh && !reason.includes(retry)
    ? `Validate again later, or ${retry}.`
    : 'Validate again later.';
}

function schemaLine(generatedAt: string | undefined, refresh: boolean): string {
  const source =
    generatedAt === undefined ? 'cached by gremlin-mcp' : `generated at ${generatedAt}`;
  return refresh
    ? `Schema: checked against the schema ${source}. If the graph changed since, call ${TOOL_NAMES.REFRESH_SCHEMA_CACHE} and validate again.`
    : `Schema: checked against the schema ${source}, which may be up to 5 minutes old. If the graph changed since, validate again after that.`;
}

function readOnlyLine(sideEffects: SideEffectsReport): string {
  switch (sideEffects.readOnly) {
    case 'yes':
      return 'Read-only: yes.';
    case 'no':
      return `Read-only: no (${sideEffects.mutating.join(', ')}). Do not run it just to test it.`;
    case 'unknown':
      return `Read-only: unknown (${sideEffects.unknown.join(', ')}). Do not run it just to test it.`;
  }
}

/** Drops the optional arrays of an entry that are empty. */
function compactEntry(entry: SchemaEntry): SchemaEntry {
  const out: SchemaEntry = { ...entry };
  for (const field of ['sampled_on', 'elsewhere', 'suggestions', 'available'] as const) {
    if (out[field]?.length === 0) {
      delete out[field];
    }
  }
  return out;
}

/** Drops an empty `available` list of a problem. */
function compactProblem(problem: Problem): Problem {
  if (problem.problem === 'no_traversal' || problem.available?.length !== 0) {
    return problem;
  }
  const out: SchemaProblem = { ...problem };
  delete out.available;
  return out;
}

/**
 * Builds the result of a validation: fields, decision and summary lines. Empty arrays and
 * absent optional fields are omitted.
 */
export function buildResult(input: ResultInput): ValidationResult {
  const { result, checks } = decide(input);
  const refresh = input.registeredTools.has(TOOL_NAMES.REFRESH_SCHEMA_CACHE);
  const syntaxErrors = input.syntax.error ? 1 : 0;

  const lines = [
    overallLine(result, syntaxErrors + input.problems.length, input.unverified.length),
  ];
  if (input.syntax.error) {
    const { message, line, column } = input.syntax.error;
    lines.push(
      `Problem: ${message.replace(/\.$/, '')} (line ${line}, column ${column}). Fix the syntax and validate again.`
    );
  }
  lines.push(...input.problems.map(problem => problemLine(problem, input.schema, refresh)));
  lines.push(...input.unverified.map(entry => unverifiedLine(entry, input.schema, refresh)));
  if (input.schema.used) {
    lines.push(schemaLine(input.schema.generated_at, refresh));
  }
  if (input.syntax.valid && input.sideEffects) {
    lines.push(readOnlyLine(input.sideEffects));
  }

  const schema: SchemaReport = input.schema.used
    ? input.schema.generated_at === undefined
      ? { used: true }
      : { used: true, generated_at: input.schema.generated_at }
    : { used: false, reason: input.schema.reason };

  const out: ValidationResult = {
    result,
    summary: lines.join('\n'),
    checks,
    syntax: input.syntax,
    schema,
  };
  if (input.problems.length > 0) {
    out.problems = input.problems.map(compactProblem);
  }
  if (input.unverified.length > 0) {
    out.unverified = input.unverified.map(compactEntry);
  }
  if (input.newNames.length > 0) {
    out.new_names = [...input.newNames];
  }
  if (input.syntax.valid && input.sideEffects) {
    out.read_only = input.sideEffects.readOnly;
    if (input.sideEffects.readOnly === 'no') {
      out.known_mutating_steps = [...input.sideEffects.mutating];
    }
    if (input.sideEffects.unknown.length > 0) {
      out.steps_with_unknown_effects = [...input.sideEffects.unknown];
    }
  }
  return out;
}
