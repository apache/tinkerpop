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
 * from up to PROPERTY_KEY_SAMPLE_LIMIT elements per label, so a missing key is a problem only when
 * the schema's counts prove every element of the candidate labels was sampled; otherwise it is
 * reported as unverified, with a query that confirms it.
 */

import { PROPERTY_KEY_SAMPLE_LIMIT } from '../gremlin/query-utils.js';
import type { GraphSchema } from '../gremlin/types.js';
import { nearMatches } from './similarity.js';
import type { NameReference } from './units.js';

/** A name the schema data proves wrong. */
export interface SchemaProblem {
  problem: 'unknown' | 'wrong_kind' | 'wrong_label';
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
  sampled_on?: string[];
  elsewhere?: string[];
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
const plural = (kind: ElementKind | 'unknown'): string =>
  kind === 'vertex' ? 'vertices' : kind === 'edge' ? 'edges' : 'vertices and edges';

const unique = (names: Iterable<string>): string[] => [...new Set(names)];
const sorted = (names: Iterable<string>): string[] => unique(names).sort();

function joinAnd(items: readonly string[]): string {
  return items.length <= 1
    ? items.join('')
    : `${items.slice(0, -1).join(', ')} and ${items[items.length - 1]}`;
}

function capped(names: Iterable<string>): { available: string[]; available_more?: number } {
  const all = sorted(names);
  return all.length <= MAX_AVAILABLE
    ? { available: all }
    : { available: all.slice(0, MAX_AVAILABLE), available_more: all.length - MAX_AVAILABLE };
}

function roleText(ref: NameReference): string {
  const kind = ref.kind === 'vertex' || ref.kind === 'edge' ? `${ref.kind} ` : '';
  return ref.as === 'label' ? `${kind}label` : `${kind}property key`;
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

/** The candidate labels of a key reference, and whether the chain fixed them. */
interface Candidates {
  readonly kinds: readonly ElementKind[];
  readonly labels: readonly LabelInfo[];
  readonly fixed: boolean;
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

  private candidates(ref: NameReference): Candidates {
    const kinds = this.kindsOf(ref);
    if (ref.kind === 'vertex' || ref.kind === 'edge') {
      const kind = ref.kind;
      const fixed = unique(ref.labels ?? []).flatMap(label =>
        this.index.labels[kind].filter(l => l.label === label)
      );
      if (fixed.length > 0) {
        return { kinds, labels: fixed, fixed: true };
      }
    }
    return { kinds, labels: kinds.flatMap(kind => this.index.labels[kind]), fixed: false };
  }

  /** Keys of the candidate labels first, then of the other labels of the same kind. */
  private keyCandidates(c: Candidates): string[] {
    const rest = c.kinds
      .flatMap(kind => this.index.labels[kind])
      .filter(l => !c.labels.includes(l));
    return unique([...c.labels.flatMap(l => l.keys), ...rest.flatMap(l => l.keys)]);
  }

  /** Near matches of a key the candidate labels lack; for `id` and `label`, the T hint first. */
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

  private key(ref: NameReference): void {
    if (ref.kind === 'unknown') {
      this.kindUnknown = true;
    }
    const c = this.candidates(ref);
    if (c.labels.some(l => l.keys.includes(ref.name))) {
      return;
    }
    const sameKind = c.kinds
      .flatMap(kind => this.index.labels[kind])
      .filter(l => !c.labels.includes(l) && l.keys.includes(ref.name));
    const otherKind =
      ref.kind === 'vertex' || ref.kind === 'edge'
        ? this.index.labels[other(ref.kind)].filter(l => l.keys.includes(ref.name))
        : [];
    const candidates = this.keyCandidates(c);
    const suggestions = this.keySuggestions(ref.name, candidates);
    const proven = c.labels.every(
      l => l.count !== undefined && l.count <= PROPERTY_KEY_SAMPLE_LIMIT
    );
    if (proven) {
      this.keyProblem(ref, c, sameKind, otherKind, suggestions);
    } else {
      this.sampledKey(ref, c, sameKind, otherKind, suggestions);
    }
  }

  private keyProblem(
    ref: NameReference,
    c: Candidates,
    sameKind: LabelInfo[],
    otherKind: LabelInfo[],
    suggestions: string[]
  ): void {
    const names = (labels: readonly LabelInfo[]) => sorted(labels.map(l => l.label)).join(', ');
    let problem: SchemaProblem['problem'];
    let message: string;
    if (sameKind.length > 0) {
      problem = 'wrong_label';
      message = `'${ref.name}' is not a key of ${names(c.labels)}; it is a key of ${names(sameKind)}`;
    } else if (otherKind.length > 0) {
      const kind = ref.kind as ElementKind;
      problem = 'wrong_kind';
      message =
        `'${ref.name}' is not ${article(kind)} ${kind} property key; ` +
        `it is a key of the ${other(kind)} labels ${names(otherKind)}`;
    } else {
      problem = 'unknown';
      message = `no ${roleText(ref)} '${ref.name}' ${this.absentWhere(ref, c)}`;
    }
    this.problems.push({
      problem,
      as: roleText(ref),
      name: ref.name,
      line: ref.line,
      column: ref.column,
      message,
      suggestions,
    });
  }

  /** Where a proven-absent key was looked for, and why the look was complete. */
  private absentWhere(ref: NameReference, c: Candidates): string {
    const kind = ref.kind === 'vertex' || ref.kind === 'edge' ? ref.kind : 'unknown';
    if (c.labels.length === 0) {
      return this.index.empty
        ? 'in the schema; the schema has no labels'
        : `in the schema; the schema has no ${kind} labels`;
    }
    const total = c.labels.reduce((sum, l) => sum + (l.count ?? 0), 0);
    if (!c.fixed) {
      const any = kind === 'unknown' ? 'any label' : `any ${kind} label`;
      return `on ${any}; all ${total} ${plural(kind)} were sampled`;
    }
    const where = unique(c.labels.map(l => l.label)).join(', ');
    const counts = joinAnd(c.labels.map(l => `${l.count} ${l.label}`));
    return `on ${where}; all ${counts} ${plural(kind)} were sampled`;
  }

  private sampledKey(
    ref: NameReference,
    c: Candidates,
    sameKind: LabelInfo[],
    otherKind: LabelInfo[],
    suggestions: string[]
  ): void {
    const kind = ref.kind === 'vertex' || ref.kind === 'edge' ? ref.kind : 'unknown';
    const sampledOn = unique(c.labels.map(l => l.label));
    const elsewhere = unique([
      ...sorted(sameKind.map(l => l.label)),
      ...sorted(otherKind.map(l => l.label)),
    ]);
    const where = c.fixed ? sampledOn.join(', ') : undefined;
    const parts: string[] = [];
    if (elsewhere.length === 0) {
      const of = where ?? (kind === 'unknown' ? 'each label' : `each ${kind} label`);
      parts.push(
        `not among the keys sampled from up to ${PROPERTY_KEY_SAMPLE_LIMIT} elements of ${of}`,
        'it may exist on elements outside the sample'
      );
    } else {
      const any = kind === 'unknown' ? 'any label' : `any ${kind} label`;
      parts.push(`not among the keys sampled for ${where ?? any}`);
      if (sameKind.length > 0) {
        parts.push(`sampled on ${sorted(sameKind.map(l => l.label)).join(', ')}`);
      }
      if (otherKind.length > 0) {
        const otherName = other(kind as ElementKind);
        parts.push(
          `sampled as ${article(otherName)} ${otherName} property key on ` +
            sorted(otherKind.map(l => l.label)).join(', ')
        );
      }
    }
    if (!c.fixed) {
      parts.push(
        `the confirming query may scan every ${kind === 'unknown' ? 'vertex and edge' : kind}`
      );
    }
    this.unverified.push({
      what: `${roleText(ref)} '${ref.name}'`,
      as: roleText(ref),
      name: ref.name,
      line: ref.line,
      column: ref.column,
      sampled_on: sampledOn,
      elsewhere,
      reason: parts.join('; '),
      suggestions,
      ...capped(c.labels.flatMap(l => l.keys)),
      confirm: confirmQuery(ref, c, sampledOn),
    });
  }

  private newName(ref: NameReference): void {
    let exists: boolean;
    let candidates: string[];
    if (ref.as === 'label') {
      const kinds = this.kindsOf(ref);
      exists = kinds.some(kind => this.index.hasLabel(kind, ref.name));
      candidates = this.index.labelNames(kinds);
    } else if (ref.rule === 'map_key') {
      candidates = this.index.allKeys();
      exists = candidates.includes(ref.name);
    } else {
      const c = this.candidates(ref);
      exists = c.labels.some(l => l.keys.includes(ref.name));
      candidates = this.keyCandidates(c);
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

function confirmQuery(ref: NameReference, c: Candidates, labels: readonly string[]): string {
  const key = gremlinString(ref.name);
  if (ref.kind === 'vertex' || ref.kind === 'edge') {
    const start = ref.kind === 'vertex' ? 'g.V()' : 'g.E()';
    const hasLabel = c.fixed ? `.hasLabel(${labels.map(gremlinString).join(', ')})` : '';
    return `${start}${hasLabel}.has(${key}).limit(1).count()`;
  }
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
