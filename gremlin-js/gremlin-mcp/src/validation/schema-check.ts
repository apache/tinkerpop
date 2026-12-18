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
 * @fileoverview Checks the labels and property keys a query names against the graph schema.
 *
 * Labels are complete in the schema, so a missing label is a problem. Property keys are sampled
 * from up to PROPERTY_KEY_SAMPLE_LIMIT elements per label and checked against the keys of every
 * label, whatever label the query is on, so a missing key is a problem only when the schema's
 * counts prove every element of every label was sampled; otherwise it is reported as unverified,
 * with a query that confirms it.
 */

import { PROPERTY_KEY_SAMPLE_LIMIT } from '../gremlin/query-utils.js';
import type { GraphSchema } from '../gremlin/types.js';
import { nearMatches } from './similarity.js';
import type { NameReference } from './units.js';

/** A name the schema data proves wrong. */
export interface SchemaProblem {
  problem: 'unknown' | 'wrong_kind';
  as: string;
  name: string;
  line: number;
  column: number;
  message: string;
  suggestions: string[];
  available?: string[];
  available_more?: number;
}

/** Something the schema could not settle. */
export interface SchemaEntry {
  what: string;
  reason: string;
  line?: number;
  column?: number;
  count?: number;
  first?: { line: number; column: number };
  as?: string;
  name?: string;
  suggestions?: string[];
  available?: string[];
  available_more?: number;
  confirm?: string;
}

/** A name the query writes that the schema does not have yet. */
export interface NewName {
  name: string;
  as: string;
  line: number;
  column: number;
  suggestions: string[];
}

export interface SchemaCheckResult {
  problems: SchemaProblem[];
  unverified: SchemaEntry[];
  new_names: NewName[];
}

type ElementKind = 'vertex' | 'edge';

interface LabelInfo {
  readonly kind: ElementKind;
  readonly label: string;
  readonly keys: readonly string[];
  readonly count: number | undefined;
}

const MAX_AVAILABLE = 25;

const ELEMENT_KIND_ENTRY: SchemaEntry = {
  what: 'element kind',
  reason:
    'some names were checked against both vertex and edge labels because the element kind could not be determined',
};

const SPECIAL_KEYS: Readonly<Record<string, string>> = {
  id: 'use T.id, or id(), for the element id',
  label: 'use T.label, or label(), for the element label',
};

const ESCAPES: Readonly<Record<string, string>> = {
  '\\': '\\\\',
  "'": "\\'",
  '\b': '\\b',
  '\t': '\\t',
  '\n': '\\n',
  '\f': '\\f',
  '\r': '\\r',
};

/**
 * Writes a name as a single-quoted gremlin-lang string: backslash and quote escaped, the control
 * characters with a short escape written that way, any other control character as `\uXXXX`.
 */
export function gremlinString(name: string): string {
  let out = "'";
  for (const ch of name) {
    const escape = ESCAPES[ch];
    if (escape !== undefined) {
      out += escape;
    } else if (/\p{Cc}/u.test(ch)) {
      out += '\\u' + ch.charCodeAt(0).toString(16).padStart(4, '0');
    } else {
      out += ch;
    }
  }
  return out + "'";
}

/** The value-types entry when the query has values in property or id positions. */
export function valueTypesEntry(
  count: number,
  first?: { line: number; column: number }
): SchemaEntry | undefined {
  if (count === 0) {
    return undefined;
  }
  return {
    what: 'value types',
    count,
    ...(first ? { first } : {}),
    reason:
      'values are not checked against property or id types; the schema does not record TinkerPop types',
  };
}

const other = (kind: ElementKind): ElementKind => (kind === 'vertex' ? 'edge' : 'vertex');
const article = (kind: ElementKind): string => (kind === 'edge' ? 'an' : 'a');
const unique = (names: Iterable<string>): string[] => [...new Set(names)];
const sorted = (names: Iterable<string>): string[] => unique(names).sort();

function capped(names: Iterable<string>): { available: string[]; available_more?: number } {
  const all = sorted(names);
  return all.length <= MAX_AVAILABLE
    ? { available: all }
    : { available: all.slice(0, MAX_AVAILABLE), available_more: all.length - MAX_AVAILABLE };
}

/** How a reference is named in texts: labels with their element kind, property keys without one. */
function roleText(ref: NameReference): string {
  if (ref.as === 'property_key') {
    return 'property key';
  }
  return ref.kind === 'vertex' || ref.kind === 'edge' ? `${ref.kind} label` : 'label';
}

class SchemaIndex {
  readonly labels: Record<ElementKind, LabelInfo[]>;
  readonly empty: boolean;

  constructor(schema: GraphSchema) {
    this.labels = {
      vertex: schema.vertices.map(v => this.info('vertex', v)),
      edge: schema.edges.map(e => this.info('edge', e)),
    };
    this.empty = this.labels.vertex.length === 0 && this.labels.edge.length === 0;
  }

  private info(
    kind: ElementKind,
    element: GraphSchema['vertices'][number] | GraphSchema['edges'][number]
  ): LabelInfo {
    return {
      kind,
      label: element.label,
      keys: (element.properties ?? []).map(p => p.name),
      count: element.count,
    };
  }

  labelNames(kinds: readonly ElementKind[]): string[] {
    return unique(kinds.flatMap(kind => this.labels[kind].map(l => l.label)));
  }

  hasLabel(kind: ElementKind, label: string): boolean {
    return this.labels[kind].some(l => l.label === label);
  }

  allKeys(): string[] {
    return unique([...this.labels.vertex, ...this.labels.edge].flatMap(l => l.keys));
  }
}

class Checker {
  readonly problems: SchemaProblem[] = [];
  readonly unverified: SchemaEntry[] = [];
  readonly newNames: NewName[] = [];
  private kindUnknown = false;

  constructor(private readonly index: SchemaIndex) {}

  check(ref: NameReference): void {
    if (ref.kind === 'property') {
      this.metaProperty(ref);
    } else if (ref.cls === 'new_name') {
      this.newName(ref);
    } else if (ref.as === 'label') {
      this.label(ref);
    } else if (ref.rule === 'map_key') {
      this.mapKey(ref);
    } else {
      this.key(ref);
    }
  }

  finish(): SchemaCheckResult {
    if (this.kindUnknown) {
      this.unverified.push({ ...ELEMENT_KIND_ENTRY });
    }
    return { problems: this.problems, unverified: this.unverified, new_names: this.newNames };
  }

  private metaProperty(ref: NameReference): void {
    this.unverified.push({
      what: `meta-property key '${ref.name}'`,
      as: 'meta-property key',
      name: ref.name,
      line: ref.line,
      column: ref.column,
      reason: 'the schema does not list meta-properties',
    });
  }

  private kindsOf(ref: NameReference): ElementKind[] {
    return ref.kind === 'vertex' || ref.kind === 'edge' ? [ref.kind] : ['vertex', 'edge'];
  }

  /** Near matches of a key the schema lacks; for `id` and `label`, the T hint first. */
  private keySuggestions(name: string, candidates: string[]): string[] {
    const special = SPECIAL_KEYS[name];
    const near = nearMatches(name, candidates);
    return special ? [special, ...near].slice(0, 3) : near;
  }

  private label(ref: NameReference): void {
    if (ref.kind === 'unknown') {
      this.kindUnknown = true;
      if (this.index.hasLabel('vertex', ref.name) || this.index.hasLabel('edge', ref.name)) {
        return;
      }
      const labels = this.index.labelNames(['vertex', 'edge']);
      this.labelProblem(
        ref,
        'unknown',
        `no vertex or edge label '${ref.name}' in the schema`,
        labels
      );
      return;
    }
    const kind = ref.kind as ElementKind;
    if (this.index.hasLabel(kind, ref.name)) {
      return;
    }
    const labels = this.index.labelNames([kind]);
    if (this.index.hasLabel(other(kind), ref.name)) {
      this.labelProblem(
        ref,
        'wrong_kind',
        `'${ref.name}' is ${article(other(kind))} ${other(kind)} label, used here as ${article(kind)} ${kind} label`,
        labels
      );
      return;
    }
    this.labelProblem(ref, 'unknown', `no ${kind} label '${ref.name}' in the schema`, labels);
  }

  private labelProblem(
    ref: NameReference,
    problem: SchemaProblem['problem'],
    message: string,
    labels: string[]
  ): void {
    this.problems.push({
      problem,
      as: roleText(ref),
      name: ref.name,
      line: ref.line,
      column: ref.column,
      message: this.index.empty ? `${message}; the schema has no labels` : message,
      suggestions: nearMatches(ref.name, labels),
      ...capped(labels),
    });
  }

  private mapKey(ref: NameReference): void {
    const keys = this.index.allKeys();
    if (keys.includes(ref.name)) {
      return;
    }
    this.unverified.push({
      what: `property key '${ref.name}'`,
      as: 'property key',
      name: ref.name,
      line: ref.line,
      column: ref.column,
      reason: 'not a property key in the schema; fine if it names a map key from an earlier step',
      suggestions: this.keySuggestions(ref.name, keys),
    });
  }

  /** A property key: checked against every key of every label, whatever label the query is on. */
  private key(ref: NameReference): void {
    const keys = this.index.allKeys();
    if (keys.includes(ref.name)) {
      return;
    }
    const suggestions = this.keySuggestions(ref.name, keys);
    const labels = [...this.index.labels.vertex, ...this.index.labels.edge];
    const proven = labels.every(l => l.count !== undefined && l.count <= PROPERTY_KEY_SAMPLE_LIMIT);
    if (proven) {
      const total = labels.reduce((sum, l) => sum + (l.count ?? 0), 0);
      this.problems.push({
        problem: 'unknown',
        as: 'property key',
        name: ref.name,
        line: ref.line,
        column: ref.column,
        message: this.index.empty
          ? `no property key '${ref.name}' in the schema; the schema has no labels`
          : `no property key '${ref.name}' in the schema; all ${total} vertices and edges were sampled`,
        suggestions,
      });
      return;
    }
    this.unverified.push({
      what: `property key '${ref.name}'`,
      as: 'property key',
      name: ref.name,
      line: ref.line,
      column: ref.column,
      reason:
        `not among the keys sampled from up to ${PROPERTY_KEY_SAMPLE_LIMIT} elements of each label; ` +
        'it may exist on elements outside the sample; the confirming query may scan every vertex and edge',
      suggestions,
      ...capped(keys),
      confirm: confirmQuery(ref.name),
    });
  }

  private newName(ref: NameReference): void {
    let exists: boolean;
    let candidates: string[];
    if (ref.as === 'label') {
      const kinds = this.kindsOf(ref);
      exists = kinds.some(kind => this.index.hasLabel(kind, ref.name));
      candidates = this.index.labelNames(kinds);
    } else {
      candidates = this.index.allKeys();
      exists = candidates.includes(ref.name);
    }
    if (exists) {
      return;
    }
    this.newNames.push({
      name: ref.name,
      as: roleText(ref),
      line: ref.line,
      column: ref.column,
      suggestions: nearMatches(ref.name, candidates),
    });
  }
}

/** A read-only query that answers 1 when some vertex or edge has the key, else 0. */
function confirmQuery(name: string): string {
  const key = gremlinString(name);
  return `g.union(__.V().has(${key}).limit(1), __.E().has(${key}).limit(1)).limit(1).count()`;
}

/**
 * Checks the references of a walk against the schema: looked-up names give problems or unverified
 * entries, written names the schema lacks give new names. References are handled in the order given.
 */
export function checkReferences(
  references: readonly NameReference[],
  schema: GraphSchema
): SchemaCheckResult {
  const checker = new Checker(new SchemaIndex(schema));
  for (const ref of references) {
    checker.check(ref);
  }
  return checker.finish();
}
