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
 * @fileoverview Tests for the validator's schema read: the shared cache, the failure cases and the remembered failure.
 */

import { describe, it, expect, beforeEach } from '@jest/globals';
import { Effect } from 'effect';
import { createSchemaAccess, type SchemaAccessResult } from '../src/validation/schema-access.js';
import { SCHEMA_GENERATION_TIMEOUT_QUERY } from '../src/gremlin/schema-generator.js';
import { Errors, type GremlinConnectionError, type GremlinQueryError } from '../src/errors.js';
import type { GraphSchema } from '../src/gremlin/types.js';
import {
  getGremlinConnectivityState,
  resetGremlinConnectivityStateForTests,
} from '../src/connectivity-state.js';
import { TOOL_NAMES } from '../src/constants.js';
import { stubGremlinService } from './server-fixtures.js';

const START = Date.parse('2026-01-01T00:00:00.000Z');
const MINUTE = 60 * 1000;

const schemaNamed = (label: string, generatedAt?: string): GraphSchema => ({
  vertices: [{ label, properties: [] }],
  edges: [],
  edge_patterns: [],
  ...(generatedAt === undefined
    ? {}
    : {
        metadata: {
          pattern_count: 0,
          optimization_settings: {
            sample_values_included: false,
            max_enum_values: 10,
            counts_included: false,
            enum_cardinality_threshold: 10,
          },
          generated_at: generatedAt,
        },
      }),
});

type Outcome = GraphSchema | GremlinConnectionError | GremlinQueryError;

/** A graph whose schema cache and next schema generation each test controls. */
class FakeGraph {
  cache: GraphSchema | null = null;
  next: Outcome = schemaNamed('person');
  status: 'connected' | 'disconnected' = 'connected';
  getSchemaCalls = 0;
  getStatusCalls = 0;
  clock = START;

  layer() {
    return stubGremlinService({
      getSchema: Effect.suspend(() => {
        this.getSchemaCalls++;
        const next = this.next;
        if ('_tag' in next) return Effect.fail(next);
        this.cache = next;
        return Effect.succeed(next);
      }),
      getCachedSchema: Effect.sync(() => this.cache),
      getStatus: Effect.sync(() => {
        this.getStatusCalls++;
        return { status: this.status };
      }),
    });
  }
}

let graph: FakeGraph;
let access: Effect.Effect<SchemaAccessResult, never, never>;

const read = () => Effect.runPromise(access);

const useAccess = (registeredTools?: ReadonlySet<string>) => {
  access = Effect.provide(
    createSchemaAccess({ now: () => graph.clock, registeredTools }),
    graph.layer()
  );
};

const timeout = () =>
  Errors.query('Schema generation timed out after 30000ms', SCHEMA_GENERATION_TIMEOUT_QUERY);

const remembered = (message: string, at = START) =>
  `schema generation failed at ${new Date(at).toISOString()}: ${message}`;

beforeEach(() => {
  resetGremlinConnectivityStateForTests();
  graph = new FakeGraph();
  useAccess();
});

describe('schema read', () => {
  it('uses the schema from getSchema, with generated_at when it has one', async () => {
    graph.next = schemaNamed('person', '2026-01-01T00:00:00.000Z');
    const result = await read();
    expect(result).toEqual({
      used: true,
      schema: graph.next,
      generated_at: '2026-01-01T00:00:00.000Z',
    });
  });

  it('omits generated_at when the schema has no metadata', async () => {
    const result = await read();
    expect(result).toEqual({ used: true, schema: graph.next });
    expect('generated_at' in result).toBe(false);
  });
});

describe('remembered failure', () => {
  it('remembers a failure on an empty cache and answers at once', async () => {
    graph.next = timeout();
    const message = (graph.next as GremlinQueryError).message;
    expect(await read()).toEqual({
      used: false,
      reason: `the schema could not be generated: ${message}`,
    });
    graph.clock += MINUTE;
    expect(await read()).toEqual({ used: false, reason: remembered(message) });
    expect(graph.getSchemaCalls).toBe(1);
  });

  it('never uses an expired schema left in the cache and does not call getSchema again', async () => {
    const expired = schemaNamed('expired');
    graph.cache = expired;
    graph.next = timeout();
    const message = (graph.next as GremlinQueryError).message;
    const first = await read();
    expect(first).toEqual({ used: false, reason: `the schema could not be generated: ${message}` });
    const second = await read();
    expect(second).toEqual({ used: false, reason: remembered(message) });
    expect(graph.getSchemaCalls).toBe(1);
    expect(graph.cache).toBe(expired);
  });

  it('reads again when the cache is refilled with a new object', async () => {
    graph.cache = schemaNamed('expired');
    graph.next = timeout();
    await read();
    const fresh = schemaNamed('fresh');
    graph.cache = fresh;
    graph.next = fresh;
    expect(await read()).toEqual({ used: true, schema: fresh });
    expect(graph.getSchemaCalls).toBe(2);
    graph.next = timeout();
    graph.cache = null;
    expect(await read()).toEqual({
      used: false,
      reason: `the schema could not be generated: ${timeout().message}`,
    });
    expect(graph.getSchemaCalls).toBe(3);
  });

  it('keeps the failure when the cache is emptied, then reads when it is filled', async () => {
    graph.cache = schemaNamed('expired');
    graph.next = timeout();
    const message = timeout().message;
    await read();
    graph.cache = null;
    expect(await read()).toEqual({ used: false, reason: remembered(message) });
    expect(await read()).toEqual({ used: false, reason: remembered(message) });
    expect(graph.getSchemaCalls).toBe(1);
    const fresh = schemaNamed('fresh');
    graph.cache = fresh;
    graph.next = fresh;
    expect(await read()).toEqual({ used: true, schema: fresh });
    expect(graph.getSchemaCalls).toBe(2);
  });

  it('reads again 5 minutes after the failure', async () => {
    graph.next = timeout();
    await read();
    graph.clock = START + 5 * MINUTE - 1;
    expect(await read()).toEqual({ used: false, reason: remembered(timeout().message) });
    expect(graph.getSchemaCalls).toBe(1);
    graph.clock = START + 5 * MINUTE;
    graph.next = schemaNamed('person');
    expect(await read()).toEqual({ used: true, schema: graph.next });
    expect(graph.getSchemaCalls).toBe(2);
  });

  it('names refresh_schema_cache only when it is registered', async () => {
    useAccess(new Set([TOOL_NAMES.REFRESH_SCHEMA_CACHE]));
    graph.next = timeout();
    await read();
    expect(await read()).toEqual({
      used: false,
      reason: `${remembered(timeout().message)}; call refresh_schema_cache to retry`,
    });

    graph = new FakeGraph();
    useAccess(new Set([TOOL_NAMES.GET_GRAPH_SCHEMA]));
    graph.next = timeout();
    await read();
    const result = await read();
    expect(result.used).toBe(false);
    expect(JSON.stringify(result)).not.toContain('refresh_schema_cache');
  });
});

describe('failure cases', () => {
  it('remembers a timeout without calling getStatus', async () => {
    graph.next = timeout();
    await read();
    expect(graph.getStatusCalls).toBe(0);
    expect(getGremlinConnectivityState()).toBe('unknown');
  });

  it('does not remember a connection error and marks the graph disconnected', async () => {
    graph.next = Errors.connection('Connection refused');
    const message = (graph.next as GremlinConnectionError).message;
    expect(await read()).toEqual({
      used: false,
      reason: `the graph could not be reached: ${message}`,
    });
    expect(getGremlinConnectivityState()).toBe('disconnected');
    expect(graph.getStatusCalls).toBe(0);
    expect(await read()).toEqual({
      used: false,
      reason: `the graph could not be reached: ${message}`,
    });
    expect(graph.getSchemaCalls).toBe(2);
  });

  it('treats another query error as unreachable when getStatus says disconnected', async () => {
    graph.next = Errors.query('Server closed the stream', 'g.V().label().dedup()');
    graph.status = 'disconnected';
    const message = (graph.next as GremlinQueryError).message;
    expect(await read()).toEqual({
      used: false,
      reason: `the graph could not be reached: ${message}`,
    });
    expect(graph.getStatusCalls).toBe(1);
    expect(getGremlinConnectivityState()).toBe('disconnected');
    await read();
    expect(graph.getSchemaCalls).toBe(2);
  });

  it('remembers another query error when getStatus says connected', async () => {
    graph.next = Errors.query('Property analysis failed', 'g.V().properties()');
    const message = (graph.next as GremlinQueryError).message;
    expect(await read()).toEqual({
      used: false,
      reason: `the schema could not be generated: ${message}`,
    });
    expect(graph.getStatusCalls).toBe(1);
    expect(getGremlinConnectivityState()).toBe('unknown');
    expect(await read()).toEqual({ used: false, reason: remembered(message) });
    expect(graph.getSchemaCalls).toBe(1);
  });
});
