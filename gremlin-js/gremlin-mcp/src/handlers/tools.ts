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
 * @fileoverview MCP tool handlers for Gremlin graph database operations.
 *
 * Registers MCP tools that expose Gremlin functionality including status checks,
 * schema introspection, and query execution. Uses Effect-based dependency injection
 * for service access.
 */

import { Cause, Effect, Runtime, Option, pipe } from 'effect';
import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { z } from 'zod';
import { TOOL_NAMES } from '../constants.js';
import { GremlinService } from '../gremlin/service.js';
import {
  createToolEffect,
  createStringToolEffect,
  createSuccessResponse,
  createErrorResponse,
} from './tool-patterns.js';
import { formatQuery } from 'gremlint';
import { GremlinTranslator } from 'gremlin/language';
import { normalizeAndTranslate } from '../translator/index.js';
import type { AppConfigType } from '../config.js';
import {
  markGremlinConnected,
  markGremlinDisconnected,
  isGremlinConnectionError,
} from '../connectivity-state.js';
import { validateQuery } from '../validation/index.js';
import { createSchemaAccess } from '../validation/schema-access.js';

/**
 * Input validation schemas for tool parameters.
 */

// Parameterless tools: strict empty object
const emptyInputSchema = z.object({}).strict();

// Whitespace and line comments before the first token, which the grammar skips
const LEADING_SPACE_AND_COMMENTS = /^(?:\s|\/\/[^\r\n]*)*/;

// Run Gremlin Query input
const runQueryInputSchema = z.object({
  query: z
    .string()
    .min(1, 'The Gremlin query cannot be empty')
    .max(10000, 'The Gremlin query cannot exceed 10,000 characters')
    .refine(q => q.replace(LEADING_SPACE_AND_COMMENTS, '').startsWith('g.'), {
      message: 'The Gremlin query must start with "g."',
    })
    .describe('The Gremlin query to execute'),
});

// Format Gremlin Query input - allow any string and expose gremlint options as top-level optional fields
const formatQueryInputSchema = z
  .object({
    query: z.string().describe('The Gremlin query (or any string) to format'),
    // Expose gremlint options as optional top-level fields
    indentation: z.number().int().nonnegative().optional(),
    maxLineLength: z.number().int().positive().optional(),
    shouldPlaceDotsAfterLineBreaks: z.boolean().optional(),
  })
  .strict();

// Translate Gremlin Query input
const TRANSLATE_TARGETS = [
  'canonical',
  'javascript',
  'python',
  'go',
  'dotnet',
  'java',
  'groovy',
  'anonymized',
] as const;
type TranslateTarget = (typeof TRANSLATE_TARGETS)[number];

const toUnknownRecord = (value: unknown): Record<string, unknown> | null =>
  typeof value === 'object' && value !== null ? (value as Record<string, unknown>) : null;

const TARGET_TO_TRANSLATOR_KEY: Record<TranslateTarget, string> = {
  canonical: 'CANONICAL',
  javascript: 'JAVASCRIPT',
  python: 'PYTHON',
  go: 'GO',
  dotnet: 'DOTNET',
  java: 'JAVA',
  groovy: 'GROOVY',
  anonymized: 'ANONYMIZED',
};

const TRANSLATE_SOURCES = [
  'canonical',
  'javascript',
  'python',
  'go',
  'dotnet',
  'java',
  'groovy',
  'auto',
] as const;

const translateQueryInputSchema = z
  .object({
    gremlin: z
      .string()
      .min(1, 'The Gremlin query cannot be empty')
      .describe(
        'The Gremlin query string to translate. When source is omitted or "canonical", must use canonical Gremlin ANTLR grammar format. For any other source value, the query will be normalized automatically.'
      ),
    target: z.enum(TRANSLATE_TARGETS).describe('The target language to translate into'),
    source: z
      .enum(TRANSLATE_SOURCES)
      .optional()
      .describe(
        'The source dialect of the input query. Omit or use "auto" to normalize automatically via LLM before translating (default behavior). Use "canonical" to skip normalization and translate directly (only if your input is already in canonical Gremlin ANTLR grammar format).'
      ),
    traversalSource: z
      .string()
      .optional()
      .describe('The traversal source variable name (default: "g")'),
  })
  .strict();

// Validate Gremlin Query input: same limits as run_gremlin_query, but no "g." check, so that a query not starting
// with g gets a positioned syntax error instead of a tool error
const validateQueryInputSchema = z
  .object({
    query: z
      .string()
      .min(1, 'The Gremlin query cannot be empty')
      .max(10000, 'The Gremlin query cannot exceed 10,000 characters')
      .describe('The Gremlin query to check'),
  })
  .strict();

/**
 * Records the connectivity state from the outcome of a graph operation.
 */
const withOperationConnectivityTracking = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  pipe(
    effect,
    Effect.tap(() => Effect.sync(markGremlinConnected)),
    Effect.tapError(error =>
      Effect.sync(() => {
        if (isGremlinConnectionError(error)) {
          markGremlinDisconnected();
        }
      })
    )
  );

/**
 * Registers MCP tool handlers with the server.
 *
 * A tool is registered only when it is in `registered`, the set registeredTools builds from the selected tool
 * groups, the endpoint and the docs.
 *
 * @param server - MCP server instance
 * @param runtime - Effect runtime with Gremlin service
 * @param config - Application configuration
 * @param registered - The names of the tools the server registers
 */
export function registerEffectToolHandlers(
  server: McpServer,
  runtime: Runtime.Runtime<GremlinService>,
  config: AppConfigType,
  registered: ReadonlySet<string>
): void {
  registerGraphTools(server, runtime, registered);
  registerUtilityTools(server, runtime, registered);
  if (registered.has(TOOL_NAMES.VALIDATE_GREMLIN_QUERY)) {
    registerValidationTool(server, runtime, config, registered);
  }
}

/**
 * Builds the validate_gremlin_query description: the opening depends on whether a graph is configured, and the
 * schema clause names get_graph_schema and refresh_schema_cache only when get_graph_schema is registered.
 */
function validationToolDescription(endpoint: boolean, registered: ReadonlySet<string>): string {
  const opening = endpoint
    ? 'Check a Gremlin query without running it, before you run it or answer with it. Parses it with the Gremlin ' +
      'grammar and checks its vertex labels, edge labels and property keys against the graph schema, with near ' +
      'matches for unknown names. Labels are checked against the full label list; property keys against keys ' +
      'sampled from up to 100 elements per label, so a key missing from the sample is unverified, with a ' +
      'read-only query that confirms it.'
    : 'Check a Gremlin query without running it, before you answer with it. Parses it with the Gremlin grammar ' +
      'and reports syntax errors. No graph is configured, so labels, property keys and value types are unverified.';
  const definitions =
    'The result is problems_found when the query has a syntax error or names a label or key the schema proves ' +
    'wrong. It is unverified when no problem was found but something could not be checked, as the unverified ' +
    'list says. It is no_problems_found when the syntax and every label and key were checked and nothing is ' +
    'unverified. read_only says whether every step only reads (yes, no or unknown). Line and column are 1-based.';
  const schemaClause = !endpoint
    ? undefined
    : registered.has(TOOL_NAMES.GET_GRAPH_SCHEMA)
      ? `Fetches the schema as ${TOOL_NAMES.GET_GRAPH_SCHEMA} does when it is not cached; if the graph changed ` +
        `since, call ${TOOL_NAMES.REFRESH_SCHEMA_CACHE} first.`
      : "Reads the graph's schema when it is not cached and keeps it for 5 minutes.";
  return [opening, definitions, ...(schemaClause === undefined ? [] : [schemaClause])].join(' ');
}

/**
 * Registers validate_gremlin_query, with or without an endpoint. The schema access, and the schema generation
 * failure it remembers, is created once here and shared by every call.
 */
function registerValidationTool(
  server: McpServer,
  runtime: Runtime.Runtime<GremlinService>,
  config: AppConfigType,
  registered: ReadonlySet<string>
): void {
  const endpoint = Option.isSome(config.gremlin.endpoint);
  const schemaAccess = createSchemaAccess({ registeredTools: registered });
  const warnedSteps = new Set<string>();
  const onUnclassifiedSteps = (steps: readonly string[]) =>
    Effect.forEach(
      steps.filter(step => !warnedSteps.has(step)),
      step =>
        pipe(
          Effect.sync(() => warnedSteps.add(step)),
          Effect.zipRight(
            Effect.logWarning('Query validation found a step with no known side effects', { step })
          )
        ),
      { discard: true }
    );

  server.registerTool(
    TOOL_NAMES.VALIDATE_GREMLIN_QUERY,
    {
      title: 'Validate Gremlin Query',
      description: validationToolDescription(endpoint, registered),
      inputSchema: validateQueryInputSchema.shape,
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
        idempotentHint: true,
        openWorldHint: true,
      },
    },
    (args: unknown) => {
      const { query } = validateQueryInputSchema.parse(args);
      return Effect.runPromise(
        pipe(
          Effect.suspend(() =>
            validateQuery(query, {
              endpoint,
              registeredTools: registered,
              schemaAccess,
              onUnclassifiedSteps,
            })
          ),
          Effect.map(createSuccessResponse),
          Effect.catchAllCause(cause => {
            const error = Cause.squash(cause);
            const message = error instanceof Error ? error.message : String(error);
            return pipe(
              Effect.logError('Query validation failed', {
                queryLength: query.length,
                error: message,
              }),
              Effect.as(
                createErrorResponse(`${TOOL_NAMES.VALIDATE_GREMLIN_QUERY} failed: ${message}`)
              )
            );
          }),
          Effect.provide(runtime)
        )
      );
    }
  );
}

/**
 * Builds the run_gremlin_query description: when validate_gremlin_query is registered, it says which validation
 * results allow a test run.
 */
function runQueryDescription(registered: ReadonlySet<string>): string {
  const opening = 'Execute a Gremlin traversal query against the graph database.';
  return registered.has(TOOL_NAMES.VALIDATE_GREMLIN_QUERY)
    ? `${opening} To test a draft before you answer, run it only when ${TOOL_NAMES.VALIDATE_GREMLIN_QUERY} ` +
        'returned result "no_problems_found" and read_only "yes", or run the confirm query of one of its ' +
        'unverified entries; never run a query that adds, changes or drops data just to test it.'
    : `${opening} Never run a query that adds, changes or drops data just to test it.`;
}

/**
 * Registers the graph-connectivity tools (status, schema, query) that are in `registered`.
 */
function registerGraphTools(
  server: McpServer,
  runtime: Runtime.Runtime<GremlinService>,
  registered: ReadonlySet<string>
): void {
  const getTrackedStatus = pipe(
    GremlinService,
    Effect.andThen(service => service.getStatus),
    Effect.tap(statusObj =>
      Effect.sync(() => {
        if (statusObj.status === 'connected') {
          markGremlinConnected();
        } else {
          markGremlinDisconnected();
        }
      })
    ),
    Effect.map(statusObj => statusObj.status)
  );

  // Get Graph Status
  if (registered.has(TOOL_NAMES.GET_GRAPH_STATUS)) {
    server.registerTool(
      TOOL_NAMES.GET_GRAPH_STATUS,
      {
        title: 'Get Graph Status',
        description: 'Get the connection status of the Gremlin graph database',
        inputSchema: emptyInputSchema.shape,
      },
      () =>
        Effect.runPromise(
          pipe(
            createStringToolEffect(getTrackedStatus, 'Connection status check failed'),
            Effect.provide(runtime)
          )
        )
    );
  }

  // Get Graph Schema
  if (registered.has(TOOL_NAMES.GET_GRAPH_SCHEMA)) {
    server.registerTool(
      TOOL_NAMES.GET_GRAPH_SCHEMA,
      {
        title: 'Get Graph Schema',
        description:
          "Get the graph's schema: vertex and edge labels, their property keys, and which vertex labels each " +
          'edge label connects. Call it before writing a query for a graph whose schema you have not read in ' +
          'this conversation, even if its names look familiar. Cached for 5 minutes; call ' +
          `${TOOL_NAMES.REFRESH_SCHEMA_CACHE} after the graph changes.`,
        inputSchema: emptyInputSchema.shape,
      },
      () =>
        Effect.runPromise(
          pipe(
            createToolEffect(
              withOperationConnectivityTracking(
                Effect.andThen(GremlinService, service => service.getSchema)
              ),
              'Schema retrieval failed'
            ),
            Effect.provide(runtime)
          )
        )
    );
  }

  // Refresh Schema Cache
  if (registered.has(TOOL_NAMES.REFRESH_SCHEMA_CACHE)) {
    server.registerTool(
      TOOL_NAMES.REFRESH_SCHEMA_CACHE,
      {
        title: 'Refresh Schema Cache',
        description: 'Force an immediate refresh of the graph schema cache',
        inputSchema: emptyInputSchema.shape,
      },
      () =>
        Effect.runPromise(
          pipe(
            createStringToolEffect(
              withOperationConnectivityTracking(
                Effect.andThen(GremlinService, service =>
                  Effect.map(
                    service.refreshSchemaCache,
                    () => 'Schema cache refreshed successfully.'
                  )
                )
              ),
              'Failed to refresh schema'
            ),
            Effect.provide(runtime)
          )
        )
    );
  }

  // Run Gremlin Query
  if (registered.has(TOOL_NAMES.RUN_GREMLIN_QUERY)) {
    // A failed query points at the docs search when it is registered
    const failureHint = registered.has(TOOL_NAMES.SEARCH_GREMLIN_DOCS)
      ? {
          hint: `If a step or its arguments may be wrong, look it up with ${TOOL_NAMES.SEARCH_GREMLIN_DOCS}.`,
        }
      : {};
    server.registerTool(
      TOOL_NAMES.RUN_GREMLIN_QUERY,
      {
        title: 'Run Gremlin Query',
        description: runQueryDescription(registered),
        inputSchema: runQueryInputSchema.shape,
      },
      (args: unknown) => {
        const { query } = runQueryInputSchema.parse(args);
        return Effect.runPromise(
          pipe(
            GremlinService,
            Effect.andThen(service =>
              withOperationConnectivityTracking(service.executeQuery(query))
            ),
            Effect.map(createSuccessResponse),
            Effect.catchAll(error => {
              const errorResponse = {
                results: [],
                message: error.message,
                ...failureHint,
              };
              return Effect.succeed(createSuccessResponse(errorResponse));
            }),
            Effect.provide(runtime)
          )
        );
      }
    );
  }
}

/**
 * Registers the utility tools (translate, format) that are in `registered`; they do not require a Gremlin server.
 */
function registerUtilityTools(
  server: McpServer,
  runtime: Runtime.Runtime<GremlinService>,
  registered: ReadonlySet<string>
): void {
  // Translate Gremlin Query
  if (registered.has(TOOL_NAMES.TRANSLATE_GREMLIN_QUERY)) {
    server.registerTool(
      TOOL_NAMES.TRANSLATE_GREMLIN_QUERY,
      {
        title: 'Translate Gremlin Query',
        description:
          'Translate a Gremlin query into another language variant. By default, automatically normalizes the input via LLM before translating. Set source to "canonical" to skip normalization if the input is already in canonical Gremlin ANTLR grammar format.',
        inputSchema: translateQueryInputSchema.shape,
      },
      (args: unknown) => {
        const { gremlin, target, source, traversalSource } = translateQueryInputSchema.parse(args);
        const translatorKey = TARGET_TO_TRANSLATOR_KEY[target];
        const tsource = traversalSource ?? 'g';

        if (source === 'canonical') {
          // Approach 1: direct translation, canonical input assumed
          try {
            const result = GremlinTranslator.translate(
              gremlin,
              tsource,
              translatorKey as Parameters<typeof GremlinTranslator.translate>[2]
            );
            return Promise.resolve(
              createSuccessResponse({
                success: true,
                original: result.getOriginal(),
                translated: result.getTranslated(),
                target,
              })
            );
          } catch (error) {
            return Promise.resolve(
              createSuccessResponse({
                success: false,
                error: error instanceof Error ? error.message : String(error),
                target,
              })
            );
          }
        }

        // Approach 2+5: mechanical normalization then LLM normalization via MCP sampling
        return Effect.runPromise(
          pipe(
            Effect.tryPromise(() =>
              normalizeAndTranslate(gremlin, translatorKey, tsource, server.server)
            ),
            Effect.map(result =>
              createSuccessResponse({
                success: true,
                original: result.original,
                normalized: result.normalized,
                translated: result.translated,
                target,
                ...(result.llmNormalizationSkipped && {
                  warning:
                    'LLM normalization unavailable; result is based on mechanical normalization only and may be less accurate.',
                }),
              })
            ),
            Effect.catchAll(error =>
              Effect.succeed(
                createSuccessResponse({
                  success: false,
                  error: error instanceof Error ? error.message : String(error),
                  target,
                })
              )
            )
          )
        );
      }
    );
  }

  // Format Gremlin Query (uses local gremlint)
  if (registered.has(TOOL_NAMES.FORMAT_GREMLIN_QUERY)) {
    server.registerTool(
      TOOL_NAMES.FORMAT_GREMLIN_QUERY,
      {
        title: 'Format Gremlin Query',
        description: 'Format a Gremlin query using Gremlint and return a structured result',
        inputSchema: formatQueryInputSchema.shape,
      },
      (args: unknown) => {
        const parsed = formatQueryInputSchema.parse(args);
        const { query, indentation, maxLineLength, shouldPlaceDotsAfterLineBreaks } = parsed;

        // Build options only with fields provided (undefineds will be ignored by gremlint defaults)
        const options =
          indentation !== undefined ||
          maxLineLength !== undefined ||
          shouldPlaceDotsAfterLineBreaks !== undefined
            ? { indentation, maxLineLength, shouldPlaceDotsAfterLineBreaks }
            : undefined;

        const effect = Effect.try(() => formatQuery(query, options));

        // Map success to structured JSON and errors to structured error object (still returned as success response)
        const responseEffect = pipe(
          effect,
          Effect.map(formatted =>
            createSuccessResponse({ success: true, formattedQuery: formatted })
          ),
          Effect.catchAll(error =>
            Effect.succeed(
              createSuccessResponse({
                success: false,
                error: {
                  message: String(error),
                  // include common error fields when present to make it structured
                  name:
                    toUnknownRecord(error) && typeof toUnknownRecord(error)?.['name'] === 'string'
                      ? (toUnknownRecord(error)?.['name'] as string)
                      : undefined,
                  stack:
                    toUnknownRecord(error) && typeof toUnknownRecord(error)?.['stack'] === 'string'
                      ? (toUnknownRecord(error)?.['stack'] as string)
                      : undefined,
                  details: toUnknownRecord(error)?.['details'],
                },
              })
            )
          )
        );

        return Effect.runPromise(pipe(responseEffect, Effect.provide(runtime)));
      }
    );
  }
}
