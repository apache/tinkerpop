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
 * @fileoverview The tokens of a query the validator must account for, and the record of how it
 * classified each of them.
 *
 * A unit is a token that can name something: a string literal, a `null` in a string position, a
 * variable, or a map key that is not a string. The walk marks every unit with a class; whatever it
 * leaves unmarked is reported by the completeness pass, so a construct the walk does not know is
 * never silently treated as checked. Classes are recorded per token index, never per tree node.
 */

import { decodeStringLiteral } from 'gremlin/language';
import type { ParsedQuery, ParseNode, ParseToken } from './parse.js';

/** S: string literal, N: `null` as a string, V: variable, K: map key holding no string literal. */
export type UnitType = 'S' | 'N' | 'V' | 'K';

/** A token the validator must classify. */
export interface Unit {
  readonly type: UnitType;
  /** The terminal node of the token. */
  readonly node: ParseNode;
  readonly token: ParseToken;
}

/** How a unit is classified. */
export const UnitClass = {
  /** A name the query reads; emits a reference. */
  LOOK_UP: 1,
  /** A name the query writes; emits a reference. */
  NEW_NAME: 2,
  /** A step label, side-effect key or loop name the query declares. */
  DECLARED: 3,
  /** A value. */
  VALUE: 4,
  /** Something that cannot be checked; emits an unverified entry. */
  UNVERIFIED: 5,
} as const;

export type UnitClass = (typeof UnitClass)[keyof typeof UnitClass];

/** A label or property key the query names, handed from the walk to the schema check. */
export interface NameReference {
  token: number;
  cls: 'look_up' | 'new_name';
  as: 'label' | 'property_key';
  kind: 'vertex' | 'edge' | 'property' | 'unknown';
  rule: 'schema' | 'map_key';
  labels?: readonly string[];
  /** The decoded name. */
  name: string;
  /** 1-based start of the token. */
  line: number;
  /** 1-based start of the token. */
  column: number;
  step: string;
}

/** What a reference mark adds to each unit it records; the rest comes from the token. */
export type ReferenceTemplate = Omit<NameReference, 'token' | 'cls' | 'name' | 'line' | 'column'>;

/** Something the validator could not check. Positions are 1-based. */
export interface UnverifiedEntry {
  what: string;
  reason: string;
  line?: number;
  column?: number;
}

/** What an unverified mark reports, once, at the first token of the marked node. */
export interface UnverifiedReason {
  what: string;
  reason: string;
}

const STRING_TOKENS = [
  'EmptyStringLiteral',
  'NonEmptyStringLiteral',
  'EmptyStringSuffixLiteral',
  'StringSuffixLiteral',
] as const;

/** Contexts that are walked as traversals of their own, so a mark of an enclosing node skips them. */
const NESTED_TRAVERSALS = new Set(['NestedTraversalContext', 'TerminatedTraversalContext']);

const STEP_CONTEXT = /^Traversal(?:Method|SourceSpawnMethod|SourceSelfMethod)_/;
const STEP_RULE = /^traversal(?:Method|SourceSpawnMethod|SourceSelfMethod)_([a-zA-Z]+)/;

const NOT_RECOGNISED = 'not recognised by the validator';
const CLASSIFIED_TWICE = 'classified twice by the validator';

function children(node: ParseNode): ParseNode[] {
  const result: ParseNode[] = [];
  for (let i = 0; i < node.getChildCount(); i++) {
    const child = node.getChild(i);
    if (child) {
      result.push(child);
    }
  }
  return result;
}

function forEachTerminal(node: ParseNode, visit: (terminal: ParseNode) => void): void {
  if (node.symbol) {
    visit(node);
    return;
  }
  for (const child of children(node)) {
    forEachTerminal(child, visit);
  }
}

function firstToken(node: ParseNode): ParseToken | null {
  if (node.symbol) {
    return node.symbol;
  }
  for (const child of children(node)) {
    const token = firstToken(child);
    if (token) {
      return token;
    }
  }
  return null;
}

/**
 * Collects every unit of a tree in token order.
 */
export function collectUnits(parsed: Pick<ParsedQuery, 'tree' | 'tokenTypes'>): Unit[] {
  const types = parsed.tokenTypes;
  const stringTypes = new Set(STRING_TOKENS.map(name => types[name]));
  const units: Unit[] = [];

  const stringUnit = (terminal: ParseNode): boolean =>
    stringTypes.has(terminal.symbol!.type) && terminal.parent?.className !== 'EmptyQueryContext';

  const visit = (node: ParseNode): void => {
    const symbol = node.symbol;
    if (symbol) {
      const parent = node.parent?.className;
      if (stringUnit(node)) {
        units.push({ type: 'S', node, token: symbol });
      } else if (symbol.type === types['K_NULL'] && parent === 'StringNullableLiteralContext') {
        units.push({ type: 'N', node, token: symbol });
      } else if (symbol.type === types['Identifier'] && parent === 'VariableContext') {
        units.push({ type: 'V', node, token: symbol });
      }
      return;
    }
    if (node.className === 'MapKeyContext') {
      let holdsString = false;
      let first: ParseNode | undefined;
      forEachTerminal(node, terminal => {
        first ??= terminal;
        holdsString ||= stringUnit(terminal);
      });
      if (!holdsString && first) {
        units.push({ type: 'K', node: first, token: first.symbol! });
      }
    }
    for (const child of children(node)) {
      visit(child);
    }
  };

  visit(parsed.tree);
  return units;
}

/**
 * Names the step a node is an argument of: the nearest enclosing `TraversalMethod_*`,
 * `TraversalSourceSpawnMethod_*` or `TraversalSourceSelfMethod_*` context, named as the step
 * names of the grammar are (for example `has` for `TraversalMethod_has_StringContext`).
 */
export function enclosingStep(node: ParseNode): string | undefined {
  for (let current = node.parent; current; current = current.parent) {
    if (STEP_CONTEXT.test(current.className)) {
      const match = current.ruleName ? STEP_RULE.exec(current.ruleName) : null;
      if (match) {
        return match[1];
      }
    }
  }
  return undefined;
}

function argumentOf(node: ParseNode): string {
  const step = enclosingStep(node);
  return step ? `argument of ${step}()` : 'argument of the query';
}

/**
 * The classes the walk gives the units of one parse, with the references and unverified entries
 * the marks emit.
 */
export class UnitMarks {
  /** Every unit of the parse, in token order. */
  readonly units: readonly Unit[];

  private readonly unitsByToken = new Map<number, Unit>();
  private readonly classes = new Map<number, UnitClass>();
  private readonly counts = new Map<number, number>();
  private readonly twice = new Set<number>();
  private readonly referenceList: NameReference[] = [];
  private readonly entries: UnverifiedEntry[] = [];

  constructor(parsed: Pick<ParsedQuery, 'tree' | 'tokenTypes'>) {
    this.units = collectUnits(parsed);
    for (const unit of this.units) {
      this.unitsByToken.set(unit.token.tokenIndex, unit);
    }
  }

  /**
   * Records `cls` on every unit in `node`'s subtree, except units under a nested traversal below
   * `node`. A look-up or new-name mark with a template emits one reference per string or map-key
   * unit it classifies first; an unverified mark with a reason emits one entry at the node's first token. A unit marked
   * with two different classes becomes unverified, `classified twice by the validator`, and loses
   * its references.
   */
  mark(node: ParseNode, cls: 1 | 2, ref?: ReferenceTemplate): void;
  mark(node: ParseNode, cls: 3 | 4): void;
  mark(node: ParseNode, cls: 5, ref?: UnverifiedReason): void;
  mark(node: ParseNode, cls: UnitClass, ref?: ReferenceTemplate | UnverifiedReason): void {
    const marked: Unit[] = [];
    const collect = (current: ParseNode): void => {
      if (current.symbol) {
        const unit = this.unitsByToken.get(current.symbol.tokenIndex);
        if (unit) {
          marked.push(unit);
        }
        return;
      }
      for (const child of children(current)) {
        if (!NESTED_TRAVERSALS.has(child.className)) {
          collect(child);
        }
      }
    };
    collect(node);

    const added = marked.filter(unit => this.record(unit, cls));

    if (cls === UnitClass.UNVERIFIED) {
      if (ref) {
        const reason = ref as UnverifiedReason;
        const at = firstToken(node);
        this.entries.push({
          what: reason.what,
          reason: reason.reason,
          ...(at ? { line: at.line, column: at.column } : {}),
        });
      }
    } else if (ref && (cls === UnitClass.LOOK_UP || cls === UnitClass.NEW_NAME)) {
      const template = ref as ReferenceTemplate;
      for (const unit of added) {
        if (unit.type === 'S' || unit.type === 'K') {
          this.referenceList.push({
            token: unit.token.tokenIndex,
            cls: cls === UnitClass.LOOK_UP ? 'look_up' : 'new_name',
            ...template,
            name: unit.type === 'S' ? decodeStringLiteral(unit.token.text) : unit.token.text,
            line: unit.token.line,
            column: unit.token.column,
          });
        }
      }
    }
  }

  /** Records one mark of a unit; true when the unit had no class before. */
  private record(unit: Unit, cls: UnitClass): boolean {
    const index = unit.token.tokenIndex;
    this.counts.set(index, (this.counts.get(index) ?? 0) + 1);
    const previous = this.classes.get(index);
    if (previous === undefined) {
      this.classes.set(index, cls);
      return true;
    }
    if (previous === cls || this.twice.has(index)) {
      return false;
    }
    this.twice.add(index);
    this.classes.set(index, UnitClass.UNVERIFIED);
    for (let i = this.referenceList.length - 1; i >= 0; i--) {
      if (this.referenceList[i]!.token === index) {
        this.referenceList.splice(i, 1);
      }
    }
    this.entries.push({
      what: argumentOf(unit.node),
      reason: CLASSIFIED_TWICE,
      line: unit.token.line,
      column: unit.token.column,
    });
    return false;
  }

  /** The class of a unit token, or undefined when it is not marked (or not a unit). */
  classOf(tokenIndex: number): UnitClass | undefined {
    return this.classes.get(tokenIndex);
  }

  /** How many marks reached a token. */
  markCount(tokenIndex: number): number {
    return this.counts.get(tokenIndex) ?? 0;
  }

  /** The references the marks emitted, in the order they were marked. */
  get references(): readonly NameReference[] {
    return this.referenceList;
  }

  /** The unverified entries the marks emitted, in the order they were marked. */
  get unverified(): readonly UnverifiedEntry[] {
    return this.entries;
  }
}

/**
 * After the walk, scans the tree for units again and reports each one that has no class as
 * `{what: "argument of <step>()", reason: "not recognised by the validator"}` at its position.
 */
export function completenessPass(
  parsed: Pick<ParsedQuery, 'tree' | 'tokenTypes'>,
  marks: UnitMarks
): UnverifiedEntry[] {
  return collectUnits(parsed)
    .filter(unit => marks.classOf(unit.token.tokenIndex) === undefined)
    .map(unit => ({
      what: argumentOf(unit.node),
      reason: NOT_RECOGNISED,
      line: unit.token.line,
      column: unit.token.column,
    }));
}
