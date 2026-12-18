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
 * @fileoverview Graph schemas for validation tests: the modern graph, an org chart, a graph with
 * many labels and an empty graph. Counts are present only where a fixture says so, as when
 * GREMLIN_MCP_SCHEMA_INCLUDE_COUNTS is true.
 */

import type { GraphSchema } from '../src/gremlin/types.js';

export const GENERATED_AT = '2026-12-14T21:03:11.402Z';

type Element = GraphSchema['vertices'][number];

function element(label: string, keys: readonly string[], count?: number): Element {
  return {
    label,
    properties: keys.map(name => ({ name, type: ['String'] })),
    ...(count === undefined ? {} : { count }),
  };
}

function schema(
  vertices: Element[],
  edges: Element[],
  patterns: GraphSchema['edge_patterns'] = []
): GraphSchema {
  const countsIncluded = [...vertices, ...edges].some(e => e.count !== undefined);
  return {
    vertices,
    edges,
    edge_patterns: patterns,
    metadata: {
      pattern_count: patterns.length,
      optimization_settings: {
        sample_values_included: false,
        max_enum_values: 10,
        counts_included: countsIncluded,
        enum_cardinality_threshold: 10,
      },
      generated_at: GENERATED_AT,
    },
  };
}

type Counts = Readonly<Record<string, number>>;

function modern(counts: Counts = {}): GraphSchema {
  return schema(
    [
      element('person', ['name', 'age'], counts['person']),
      element('software', ['name', 'lang'], counts['software']),
    ],
    [
      element('knows', ['weight'], counts['knows']),
      element('created', ['weight'], counts['created']),
    ],
    [
      { left_vertex: 'person', right_vertex: 'person', relation: 'knows' },
      { left_vertex: 'person', right_vertex: 'software', relation: 'created' },
    ]
  );
}

/** The modern graph without counts. */
export const MODERN = modern();

/** The modern graph with counts. */
export const MODERN_WITH_COUNTS = modern({ person: 4, software: 2, knows: 2, created: 4 });

/** The modern graph with counts, person having more vertices than are sampled. */
export const MODERN_PERSON_OVER_LIMIT = modern({
  person: 150,
  software: 2,
  knows: 2,
  created: 4,
});

function orgChart(counts: Counts = {}): GraphSchema {
  return schema(
    [
      element('employee', ['name', 'title', 'serial', 'hireDate'], counts['employee']),
      element('company', ['name', 'contact'], counts['company']),
    ],
    [
      element('reportsTo', ['since'], counts['reportsTo']),
      element('worksIn', [], counts['worksIn']),
    ],
    [
      { left_vertex: 'employee', right_vertex: 'employee', relation: 'reportsTo' },
      { left_vertex: 'employee', right_vertex: 'company', relation: 'worksIn' },
    ]
  );
}

/** An org chart: employee vertices with a serial key, company vertices, reportsTo and worksIn edges. */
export const ORG_CHART = orgChart();

/** The org chart with counts. */
export const ORG_CHART_WITH_COUNTS = orgChart({
  employee: 42,
  company: 3,
  reportsTo: 41,
  worksIn: 42,
});

/** A graph with 30 vertex labels, label01 to label30, each with the key name. */
export const MANY_LABELS = schema(
  Array.from({ length: 30 }, (_, i) => element(`label${String(i + 1).padStart(2, '0')}`, ['name'])),
  [element('linksTo', [])]
);

/** A graph with no elements. */
export const EMPTY = schema([], []);
