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
 * @fileoverview Validates a Gremlin query: parse, walk, schema read when it is needed, schema check and result.
 */

import { Effect } from 'effect';
import { describeSyntaxError } from './messages.js';
import { parseQuery } from './parse.js';
import {
  buildResult,
  LABELS_AND_KEYS,
  NO_TRAVERSAL,
  sideEffectsEntry,
  traversalsEntry,
  type SchemaUse,
  type SyntaxReport,
  type ValidationResult,
} from './result.js';
import {
  checkReferences,
  valueTypesEntry,
  type SchemaCheckResult,
  type SchemaEntry,
} from './schema-check.js';
import type { SchemaAccessResult } from './schema-access.js';
import { classifySideEffects, type SideEffectTable } from './side-effects.js';
import { walkQuery } from './walk.js';

export type { ValidationResult } from './result.js';

/** What a validation needs from the server. */
export interface ValidationDeps<R> {
  /** Whether a graph endpoint is configured. */
  readonly endpoint: boolean;
  /** The names of the registered tools; texts name another tool only when it is among them. */
  readonly registeredTools: ReadonlySet<string>;
  /** The schema read, created once with createSchemaAccess; run only when the schema is needed. */
  readonly schemaAccess: Effect.Effect<SchemaAccessResult, never, R>;
  /** The side-effect table; the default table when absent. */
  readonly sideEffectTable?: SideEffectTable;
  /** Called with the steps of a valid query that are in no set of the side-effect table, when there are any. */
  readonly onUnclassifiedSteps?: (steps: readonly string[]) => Effect.Effect<void>;
}

const UNREACHABLE = 'the graph could not be reached';

/** Entries with a position first, by position; the order of entries is kept otherwise. */
function byPosition(a: SchemaEntry, b: SchemaEntry): number {
  if (a.line === undefined || b.line === undefined) {
    return (a.line === undefined ? 1 : 0) - (b.line === undefined ? 1 : 0);
  }
  return a.line - b.line || (a.column ?? 0) - (b.column ?? 0);
}

/**
 * Validates one query. The schema is read only when the syntax is valid, an endpoint is configured and the query
 * names at least one label or property key.
 */
export function validateQuery<R>(
  query: string,
  deps: ValidationDeps<R>
): Effect.Effect<ValidationResult, never, R> {
  return Effect.gen(function* () {
    const parsed = parseQuery(query);
    const described = describeSyntaxError(parsed, { registeredTools: deps.registeredTools });
    if (described) {
      const syntax: SyntaxReport = {
        valid: false,
        traversals: 0,
        error: described.error,
        ...(described.moreErrors ? { more_errors: true as const } : {}),
      };
      return buildResult({
        syntax,
        schema: { used: false, reason: 'the query does not parse', cause: 'syntax_invalid' },
        hasReferences: false,
        problems: [],
        unverified: [],
        newNames: [],
        registeredTools: deps.registeredTools,
      });
    }

    const walk = walkQuery(parsed, { registeredTools: deps.registeredTools });
    const syntax: SyntaxReport = {
      valid: true,
      traversals: walk.traversals,
      ...(walk.note === undefined ? {} : { note: walk.note }),
    };
    const hasReferences = walk.references.length > 0;
    const effects = classifySideEffects(parsed, deps.sideEffectTable);
    if (effects.unclassified.length > 0 && deps.onUnclassifiedSteps) {
      yield* deps.onUnclassifiedSteps(effects.unclassified);
    }
    const unknownEffects = [...new Set([...effects.unknownEffects, ...effects.unclassified])];

    let schema: SchemaUse;
    let check: SchemaCheckResult = { problems: [], unverified: [], new_names: [] };
    if (!hasReferences) {
      schema = {
        used: false,
        reason: 'the query names no labels or property keys',
        cause: 'no_references',
      };
    } else if (!deps.endpoint) {
      schema = { used: false, reason: 'no graph is configured', cause: 'no_endpoint' };
    } else {
      const access = yield* deps.schemaAccess;
      if (access.used) {
        schema =
          access.generated_at === undefined
            ? { used: true }
            : { used: true, generated_at: access.generated_at };
        check = checkReferences(walk.references, access.schema);
      } else {
        schema = {
          used: false,
          reason: access.reason,
          cause: access.reason.startsWith(UNREACHABLE) ? 'unreachable' : 'generation_failed',
        };
      }
    }

    const unverified: SchemaEntry[] = [];
    if (!schema.used && hasReferences) {
      unverified.push({ what: LABELS_AND_KEYS, reason: schema.reason });
    }
    unverified.push(...[...walk.unverified, ...check.unverified].sort(byPosition));
    const valueTypes = valueTypesEntry(walk.valueCount, walk.firstValue);
    if (valueTypes) {
      unverified.push(valueTypes);
    }
    if (unknownEffects.length > 0) {
      unverified.push(sideEffectsEntry(unknownEffects));
    }
    if (walk.traversals > 1) {
      unverified.push(traversalsEntry(walk.traversals));
    }

    return buildResult({
      syntax,
      schema,
      hasReferences,
      problems: [...(walk.traversals === 0 ? [NO_TRAVERSAL] : []), ...check.problems],
      unverified,
      newNames: check.new_names,
      registeredTools: deps.registeredTools,
      sideEffects: {
        readOnly: effects.readOnly,
        mutating: effects.mutating,
        unknown: unknownEffects,
      },
    });
  });
}
