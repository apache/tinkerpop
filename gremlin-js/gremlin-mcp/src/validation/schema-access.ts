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
 * @fileoverview Reads the graph schema for the validator from the schema cache shared with get_graph_schema, and
 * remembers a failed schema generation so that later calls answer at once instead of waiting on the graph again.
 */

import { Effect } from 'effect';
import { GremlinService } from '../gremlin/service.js';
import { SCHEMA_GENERATION_TIMEOUT_QUERY } from '../gremlin/schema-generator.js';
import type { GraphSchema } from '../gremlin/types.js';
import type { GremlinConnectionError, GremlinQueryError } from '../errors.js';
import { markGremlinDisconnected } from '../connectivity-state.js';
import { TOOL_NAMES } from '../constants.js';

/** How long a failed schema generation is remembered. */
const REMEMBER_FAILURE_MS = 5 * 60 * 1000;

/** The schema the validator checks against, or why none is used. */
export type SchemaAccessResult =
  | { readonly used: true; readonly schema: GraphSchema; readonly generated_at?: string }
  | { readonly used: false; readonly reason: string };

export interface SchemaAccessOptions {
  /** The clock, in milliseconds since the epoch. Defaults to Date.now. */
  readonly now?: () => number;
  /** The names of the registered tools; texts name refresh_schema_cache only when it is among them. */
  readonly registeredTools?: ReadonlySet<string>;
}

interface FailureRecord {
  readonly at: number;
  readonly message: string;
  cachedAtFailure: GraphSchema | null;
}

/**
 * Creates the schema read used by the validator. The returned Effect can be run once per validation; the failure it
 * remembers lives in this closure, so create it once when the tool is registered.
 */
export const createSchemaAccess = (
  options: SchemaAccessOptions = {}
): Effect.Effect<SchemaAccessResult, never, GremlinService> => {
  const now = options.now ?? Date.now;
  const refreshClause = options.registeredTools?.has(TOOL_NAMES.REFRESH_SCHEMA_CACHE)
    ? `; call ${TOOL_NAMES.REFRESH_SCHEMA_CACHE} to retry`
    : '';
  let record: FailureRecord | undefined;

  const unreachable = (message: string) =>
    Effect.gen(function* () {
      markGremlinDisconnected();
      yield* Effect.logWarning(
        'Schema for query validation not read: the graph could not be reached'
      );
      return { used: false, reason: `the graph could not be reached: ${message}` } as const;
    });

  const remember = (service: GremlinService['Type'], message: string) =>
    Effect.gen(function* () {
      const cachedAtFailure = yield* service.getCachedSchema;
      record = { at: now(), message, cachedAtFailure };
      yield* Effect.logWarning(
        'Schema for query validation not read: the schema could not be generated'
      );
      return { used: false, reason: `the schema could not be generated: ${message}` } as const;
    });

  const onFailure = (
    service: GremlinService['Type'],
    error: GremlinConnectionError | GremlinQueryError
  ): Effect.Effect<SchemaAccessResult> =>
    Effect.gen(function* () {
      if (error._tag === 'GremlinConnectionError') return yield* unreachable(error.message);
      if (error.query === SCHEMA_GENERATION_TIMEOUT_QUERY)
        return yield* remember(service, error.message);
      const status = yield* service.getStatus;
      if (status.status === 'disconnected') return yield* unreachable(error.message);
      return yield* remember(service, error.message);
    });

  const read = (service: GremlinService['Type']): Effect.Effect<SchemaAccessResult> =>
    Effect.matchEffect(service.getSchema, {
      onFailure: error => onFailure(service, error),
      onSuccess: schema => {
        record = undefined;
        const generatedAt = schema.metadata?.generated_at;
        return Effect.succeed<SchemaAccessResult>(
          generatedAt === undefined
            ? { used: true, schema }
            : { used: true, schema, generated_at: generatedAt }
        );
      },
    });

  return Effect.gen(function* () {
    const service = yield* GremlinService;
    if (record === undefined || now() - record.at >= REMEMBER_FAILURE_MS) {
      record = undefined;
      return yield* read(service);
    }
    const cached = yield* service.getCachedSchema;
    if (cached !== null && cached !== record.cachedAtFailure) {
      record = undefined;
      return yield* read(service);
    }
    if (cached === null) record.cachedAtFailure = null;
    yield* Effect.logDebug(
      'Schema for query validation not read: a recent schema generation failed'
    );
    return {
      used: false,
      reason: `schema generation failed at ${new Date(record.at).toISOString()}: ${record.message}${refreshClause}`,
    } as const;
  });
};
