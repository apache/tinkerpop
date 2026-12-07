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
 * @fileoverview Renders Gremlin driver results as plain JSON.
 *
 * The gremlin-javascript driver deserializes results into JavaScript values: graph elements, paths and trees, but also
 * Date, Set, Map with keys of any kind, bigint and Buffer. MCP responses are text, so each value is rendered as JSON
 * that keeps all of its content but not its type. Rendering never fails and never drops content: a value of a kind not
 * recognized here is rendered as its string form.
 */

import { Effect } from 'effect';
import { calculateResultMetadata } from './result-metadata.js';
import { Errors } from '../errors.js';

type Rendered = null | boolean | number | string | Rendered[] | { [key: string]: Rendered };

function constructorName(value: object): string | undefined {
  const ctor = (value as { constructor?: { name?: unknown } }).constructor;
  return ctor && typeof ctor.name === 'string' ? ctor.name : undefined;
}

function isEnumValue(value: object): value is { typeName: string; elementName: string } {
  const v = value as { typeName?: unknown; elementName?: unknown };
  return (
    constructorName(value) === 'EnumValue' &&
    typeof v.typeName === 'string' &&
    typeof v.elementName === 'string'
  );
}

function isTree(
  value: object
): value is { rootNodes(): unknown[]; childAt(key: unknown): unknown } {
  const v = value as { rootNodes?: unknown; childAt?: unknown };
  return (
    constructorName(value) === 'Tree' &&
    typeof v.rootNodes === 'function' &&
    typeof v.childAt === 'function'
  );
}

/**
 * The text a map key is written as. A graph element is written as its id, an enum such as T.id as its name and any
 * other value as its string form.
 */
function keyText(key: unknown): string {
  if (typeof key === 'string') return key;
  if (key !== null && typeof key === 'object') {
    const name = constructorName(key);
    if (name === 'Vertex' || name === 'Edge' || name === 'VertexProperty') {
      return String(renderValue((key as { id: unknown }).id));
    }
    if (isEnumValue(key)) return key.elementName;
  }
  return String(key);
}

function renderNumber(value: number): Rendered {
  // JSON has no NaN or Infinity, and JSON.stringify would turn them into null
  return Number.isFinite(value) ? value : String(value);
}

function renderProperties(properties: unknown): Rendered | undefined {
  if (properties === undefined || properties === null) return undefined;
  if (Array.isArray(properties))
    return properties.length === 0 ? undefined : properties.map(renderValue);
  return renderValue(properties);
}

function renderElement(value: object, type: 'vertex' | 'edge'): Rendered {
  const element = value as {
    id: unknown;
    label: unknown;
    labels?: unknown;
    properties?: unknown;
    inV?: unknown;
    outV?: unknown;
  };
  const rendered: { [key: string]: Rendered } = {
    id: renderValue(element.id),
    label: renderValue(element.label),
  };
  // label is only the first of a multi-label element's labels
  if (element.labels instanceof Set && element.labels.size > 1)
    rendered['labels'] = renderValue(element.labels);
  if (type === 'edge') {
    rendered['inV'] = renderValue(element.inV);
    rendered['outV'] = renderValue(element.outV);
  }
  const properties = renderProperties(element.properties);
  if (properties !== undefined) rendered['properties'] = properties;
  rendered['type'] = type;
  return rendered;
}

function renderMap(map: Map<unknown, unknown>): Rendered {
  const keys = [...map.keys()].map(keyText);
  // a map becomes an object only when no two of its keys would be written the same way
  if (new Set(keys).size === keys.length) {
    const rendered: { [key: string]: Rendered } = {};
    let i = 0;
    for (const value of map.values()) rendered[keys[i++] as string] = renderValue(value);
    return rendered;
  }
  return [...map.entries()].map(([key, value]) => ({
    key: renderValue(key),
    value: renderValue(value),
  }));
}

function renderTree(tree: { rootNodes(): unknown[]; childAt(key: unknown): unknown }): Rendered {
  return tree
    .rootNodes()
    .map(node => ({ key: renderValue(node), children: renderValue(tree.childAt(node)) }));
}

/**
 * Renders one value from the driver as JSON, keeping all of its content but not its type.
 */
export function renderValue(value: unknown): Rendered {
  if (value === null || value === undefined) return null;
  switch (typeof value) {
    case 'string':
    case 'boolean':
      return value;
    case 'number':
      return renderNumber(value);
    case 'bigint':
      // a decimal string, as a JSON number could not hold it exactly
      return value.toString();
    case 'object':
      break;
    default:
      return String(value);
  }

  if (Array.isArray(value)) return value.map(renderValue);
  if (value instanceof Set) return [...value].map(renderValue);
  if (value instanceof Map) return renderMap(value);
  if (value instanceof Date)
    return Number.isNaN(value.getTime()) ? String(value) : value.toISOString();
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');

  switch (constructorName(value)) {
    case 'Vertex':
      return renderElement(value, 'vertex');
    case 'Edge':
      return renderElement(value, 'edge');
    case 'VertexProperty':
    case 'Property': {
      const property = value as { key?: unknown; label?: unknown; value: unknown };
      return {
        key: renderValue(property.key ?? property.label ?? ''),
        value: renderValue(property.value),
        type: 'property',
      };
    }
    case 'Path': {
      const path = value as { labels?: unknown; objects?: unknown };
      return {
        labels: Array.isArray(path.labels) ? path.labels.map(renderValue) : [],
        objects: renderValue(path.objects ?? []),
        type: 'path',
      };
    }
    default:
      break;
  }
  if (isTree(value)) return renderTree(value);
  if (isEnumValue(value)) return value.toString();

  if (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null) {
    const rendered: { [key: string]: Rendered } = {};
    for (const [key, entry] of Object.entries(value)) rendered[key] = renderValue(entry);
    return rendered;
  }
  return String(value);
}

/**
 * Renders each result from the driver and describes what kinds of results they are.
 */
export const parseGremlinResultsWithMetadata = (rawResults: unknown[]) =>
  Effect.gen(function* () {
    const results = yield* Effect.try({
      try: () => rawResults.map(renderValue),
      catch: error => Errors.parse('Failed to render Gremlin results', rawResults, error),
    });
    const metadata = yield* calculateResultMetadata(results);
    return { results, metadata };
  });
