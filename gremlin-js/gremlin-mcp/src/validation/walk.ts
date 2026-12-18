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
 * @fileoverview Walks a parsed query and classifies every name-bearing token: the labels and property
 * keys it reads or writes (handed to the schema check as references), the names it declares, its
 * values, and what cannot be checked statically (unverified entries). It needs no schema.
 *
 * Steps are recognised by the generated context class names of Gremlin.g4. A step the walk does not
 * know leaves its units unmarked, and the completeness pass reports them, so nothing is silently
 * treated as checked.
 */

import { decodeStringLiteral } from 'gremlin/language';
import type { ParsedQuery, ParseNode, ParseToken } from './parse.js';
import {
  completenessPass,
  UnitClass,
  UnitMarks,
  type NameReference,
  type ReferenceTemplate,
  type UnverifiedEntry,
} from './units.js';
import { TOOL_NAMES } from '../constants.js';

/** An unverified entry; a meta-property key entry also carries `as` and `name`. */
export interface WalkEntry extends UnverifiedEntry {
  as?: 'meta-property key';
  name?: string;
}

export interface WalkOptions {
  /** The names of the registered tools; texts name run_gremlin_query only when it is among them. */
  readonly registeredTools?: ReadonlySet<string>;
}

export interface WalkResult {
  /** The labels and property keys the query reads (look_up) or writes (new_name), by position. */
  references: NameReference[];
  /** What the walk could not check, by position, the completeness pass included. */
  unverified: WalkEntry[];
  /** The number of top-level queries holding a traversal. */
  traversals: number;
  /** Set when more than one traversal was found. */
  note?: string;
  /** The number of values in property or id positions. */
  valueCount: number;
  /** The 1-based position of the first such value. */
  firstValue?: { line: number; column: number };
}

type ElementKind = 'vertex' | 'edge' | 'unknown';
type Kind = ElementKind | 'property' | 'label';

/** What the walk knows about the traversers at one point of a chain. */
interface State {
  readonly kind: Kind;
  /** For kind `property` and `label`: the kind of the element they came from. */
  readonly parent: ElementKind;
  /** Labels fixed by the chain, undefined when none are fixed. */
  readonly labels?: readonly string[];
  /** True right after values(), kept by filter steps. */
  readonly fromValues?: boolean;
  /** The nearest earlier step that is not a by(), with its input. */
  readonly modulated?: { readonly step: string; readonly input: State; readonly strings: boolean };
  /** Set after choose(label()) and kept by its option() steps: the input of the choose. */
  readonly labelChoose?: State;
}

const UNKNOWN: State = { kind: 'unknown', parent: 'unknown' };

const VERTEX_STEPS = new Set([
  'V',
  'out',
  'in',
  'both',
  'outV',
  'inV',
  'otherV',
  'bothV',
  'addV',
  'mergeV',
]);
const EDGE_STEPS = new Set(['E', 'outE', 'inE', 'bothE', 'addE', 'mergeE']);

/** Steps that keep the labels fixed by the chain, and the element kind. */
const FILTER_STEPS = new Set([
  'has',
  'hasLabel',
  'hasId',
  'hasKey',
  'hasNot',
  'hasValue',
  'where',
  'filter',
  'not',
  'and',
  'or',
  'is',
  'dedup',
  'limit',
  'range',
  'skip',
  'tail',
  'sample',
  'coin',
  'order',
  'as',
  'simplePath',
  'cyclicPath',
  'aggregate',
  'store',
  'sideEffect',
  'barrier',
  'property',
  'drop',
  'identity',
  'timeLimit',
  'by',
]);

/** Steps that keep the element kind but drop fixed labels. */
const KIND_ONLY_STEPS = new Set(['addLabel', 'dropLabel', 'dropLabels', 'emit', 'until', 'times']);

/** Steps whose by('k') names a property key of their input kind. */
const BY_KEY_STEPS = new Set(['order', 'project', 'group', 'groupCount', 'sample', 'dedup']);

/** Steps and predicates whose arguments are all values. */
const VALUE_STEPS = new Set([
  'TraversalMethod_constantContext',
  'TraversalMethod_injectContext',
  'TraversalMethod_mathContext',
  'TraversalMethod_concat_StringContext',
  'TraversalMethod_split_StringContext',
  'TraversalMethod_split_Scope_StringContext',
  'TraversalMethod_replace_String_StringContext',
  'TraversalMethod_replace_Scope_String_StringContext',
  'TraversalMethod_dateAddContext',
  'TraversalMethod_dateDiff_DateContext',
  'TraversalMethod_conjoin_StringContext',
  'TraversalMethod_combine_ObjectContext',
  'TraversalMethod_difference_ObjectContext',
  'TraversalMethod_disjunct_ObjectContext',
  'TraversalMethod_intersect_ObjectContext',
  'TraversalMethod_merge_ObjectContext',
  'TraversalMethod_product_ObjectContext',
  'TraversalMethod_fold_Object_BiFunctionContext',
  'TraversalMethod_fail_StringContext',
  'TraversalMethod_profile_StringContext',
  'TraversalMethod_with_StringContext',
  'TraversalMethod_with_String_ObjectContext',
  'TraversalMethod_call_stringContext',
  'TraversalMethod_call_string_mapContext',
  'TraversalMethod_call_string_traversalContext',
  'TraversalMethod_call_string_map_traversalContext',
  'TraversalMethod_all_PContext',
  'TraversalMethod_any_PContext',
  'TraversalMethod_none_PContext',
  'TraversalMethod_filter_PredicateContext',
  'TraversalMethod_emit_PredicateContext',
  'TraversalMethod_until_PredicateContext',
  'TraversalMethod_choose_Predicate_TraversalContext',
  'TraversalMethod_choose_Predicate_Traversal_TraversalContext',
  'TraversalMethod_option_Predicate_TraversalContext',
  'TraversalMethod_limit_Scope_longContext',
  'TraversalMethod_limit_longContext',
  'TraversalMethod_range_Scope_long_longContext',
  'TraversalMethod_range_long_longContext',
  'TraversalMethod_skip_Scope_longContext',
  'TraversalMethod_skip_longContext',
  'TraversalMethod_tail_Scope_longContext',
  'TraversalMethod_tail_longContext',
  'TraversalMethod_coinContext',
  'TraversalMethod_sample_Scope_intContext',
  'TraversalMethod_sample_intContext',
  'TraversalMethod_timeLimitContext',
  'TraversalMethod_timesContext',
  'TraversalMethod_barrier_intContext',
  'TraversalSourceSpawnMethod_injectContext',
  'TraversalSourceSpawnMethod_ioContext',
  'TraversalSourceSpawnMethod_call_stringContext',
  'TraversalSourceSpawnMethod_call_string_mapContext',
  'TraversalSourceSpawnMethod_call_string_traversalContext',
  'TraversalSourceSpawnMethod_call_string_map_traversalContext',
  'TraversalSourceSelfMethod_withSackContext',
  'TraversalSourceSelfMethod_withContext',
]);

/** Steps whose string arguments declare a step label, side-effect key or loop name. */
const DECLARING_STEPS = new Set([
  'TraversalMethod_asContext',
  'TraversalMethod_projectContext',
  'TraversalMethod_aggregate_StringContext',
  'TraversalMethod_group_StringContext',
  'TraversalMethod_groupCount_StringContext',
  'TraversalMethod_tree_StringContext',
  'TraversalMethod_subgraphContext',
]);

/** Predicates whose literals can name a label or key. */
const NAME_PREDICATES = new Set([
  'TraversalPredicate_eqContext',
  'TraversalPredicate_neqContext',
  'TraversalPredicate_withinContext',
  'TraversalPredicate_withoutContext',
]);

/** Predicates whose literals fix the labels of a chain. */
const FIXING_PREDICATES = new Set([
  'TraversalPredicate_eqContext',
  'TraversalPredicate_withinContext',
]);

const NESTED = new Set(['NestedTraversalContext', 'TerminatedTraversalContext']);

const STEP_RULE = /^traversal(?:Method|SourceSpawnMethod|SourceSelfMethod)_([a-zA-Z]+)/;

const NOT_A_STRING_KEY = 'key is not a string literal';
const NULL_NAME = 'null in place of a name; the schema has no null names';
const COMPUTED = 'computed by a traversal at run time';
const NOT_A_PROPERTY = 'key() test on something that is not a property';
const STATIC_PREDICATE = 'predicate cannot be matched against the schema statically';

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

/** The rule-context children of a node, without its terminals. */
function args(node: ParseNode): ParseNode[] {
  return children(node).filter(child => !child.symbol);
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

function lastTerminalText(node: ParseNode): string {
  let text = '';
  const visit = (current: ParseNode): void => {
    if (current.symbol) {
      text = current.symbol.text;
      return;
    }
    children(current).forEach(visit);
  };
  visit(node);
  return text;
}

function stepName(node: ParseNode): string {
  const match = node.ruleName ? STEP_RULE.exec(node.ruleName) : null;
  return match?.[1] ?? '';
}

/** What an argument node holds, looking through the single-child wrappers of the grammar. */
type Arg =
  | { type: 'string'; token: ParseToken }
  | { type: 'variable'; name: string }
  | { type: 'null'; unit: boolean }
  | { type: 'nested' }
  | { type: 'T'; t: string }
  | { type: 'other' };

function classify(node: ParseNode): Arg {
  let current: ParseNode | null = node;
  while (current) {
    switch (current.className) {
      case 'StringLiteralContext':
        return { type: 'string', token: firstToken(current)! };
      case 'VariableContext':
        return { type: 'variable', name: current.getText() };
      case 'NestedTraversalContext':
      case 'TerminatedTraversalContext':
        return { type: 'nested' };
      case 'TraversalTContext':
      case 'TraversalTLongContext':
      case 'TraversalTShortContext':
        return { type: 'T', t: lastTerminalText(current) };
      case 'NullLiteralContext':
        return { type: 'null', unit: false };
    }
    if (current.symbol) {
      return current.symbol.text === 'null' &&
        current.parent?.className === 'StringNullableLiteralContext'
        ? { type: 'null', unit: true }
        : { type: 'other' };
    }
    current = current.getChildCount() === 1 ? current.getChild(0) : null;
  }
  return { type: 'other' };
}

function elementOf(state: State): ElementKind {
  return state.kind === 'vertex' || state.kind === 'edge' ? state.kind : 'unknown';
}

function sameKind(a: State, b: State): boolean {
  return a.kind === b.kind && a.parent === b.parent;
}

/** The steps of a chainedTraversal, in order. */
function chainSteps(chain: ParseNode): ParseNode[] {
  const steps: ParseNode[] = [];
  let current: ParseNode | undefined = chain;
  while (current && current.className === 'ChainedTraversalContext') {
    const kids = args(current);
    const method = kids[kids.length - 1];
    if (method) {
      const step = args(method)[0];
      if (step) {
        steps.unshift(step);
      }
    }
    current = kids.length > 1 ? kids[0] : undefined;
  }
  return steps;
}

function chainOf(nested: ParseNode): ParseNode | undefined {
  return args(nested).find(child => child.className === 'ChainedTraversalContext');
}

/** The nested and terminated traversals directly under a node, not inside one another. */
function nestedUnder(node: ParseNode, found: ParseNode[] = []): ParseNode[] {
  for (const child of children(node)) {
    if (NESTED.has(child.className)) {
      found.push(child);
    } else if (!child.symbol) {
      nestedUnder(child, found);
    }
  }
  return found;
}

function findAll(node: ParseNode, className: string, found: ParseNode[] = []): ParseNode[] {
  if (node.className === className) {
    found.push(node);
  }
  for (const child of children(node)) {
    findAll(child, className, found);
  }
  return found;
}

/** The string literal tokens under a node, outside nested traversals. */
function stringsUnder(node: ParseNode): ParseNode[] {
  const found: ParseNode[] = [];
  const visit = (current: ParseNode): void => {
    if (current.className === 'StringLiteralContext') {
      found.push(current);
      return;
    }
    for (const child of children(current)) {
      if (!NESTED.has(child.className) && !child.symbol) {
        visit(child);
      }
    }
  };
  visit(node);
  return found;
}

/** The names a query declares, collected before the walk marks anything. */
interface Declarations {
  /** Name to the kinds of step that declare it (`as` or another). */
  readonly sources: Map<string, Set<'as' | 'other'>>;
  /** Loop names declared by repeat('a', …). */
  readonly loops: Set<string>;
}

function collectDeclarations(tree: ParseNode): Declarations {
  const sources = new Map<string, Set<'as' | 'other'>>();
  const loops = new Set<string>();
  const add = (name: string, source: 'as' | 'other'): void => {
    const set = sources.get(name) ?? new Set();
    set.add(source);
    sources.set(name, set);
  };
  const names = (node: ParseNode): string[] =>
    stringsUnder(node).map(literal => decodeStringLiteral(firstToken(literal)!.text));
  const visit = (node: ParseNode): void => {
    if (DECLARING_STEPS.has(node.className)) {
      const source = node.className === 'TraversalMethod_asContext' ? 'as' : 'other';
      names(node).forEach(name => add(name, source));
    } else if (node.className === 'TraversalSourceSelfMethod_withSideEffectContext') {
      const key = args(node)[0];
      if (key) {
        names(key).forEach(name => add(name, 'other'));
      }
    } else if (node.className === 'TraversalMethod_repeat_String_TraversalContext') {
      const key = args(node)[0];
      if (key) {
        names(key).forEach(name => {
          add(name, 'other');
          loops.add(name);
        });
      }
    }
    children(node).forEach(visit);
  };
  visit(tree);
  return { sources, loops };
}

/**
 * Top-level queries holding a rootTraversal or a transaction part, following `query.toString()`
 * inward. A bare source and an empty query hold no traversal.
 */
function countTraversals(tree: ParseNode): number {
  let count = 0;
  for (const child of children(tree)) {
    let query: ParseNode | undefined = child;
    while (query && query.className === 'QueryContext') {
      const kids = args(query);
      if (
        kids.some(
          kid =>
            kid.className === 'RootTraversalContext' || kid.className === 'TransactionPartContext'
        )
      ) {
        count++;
        break;
      }
      query = kids[0];
    }
  }
  return count;
}

function byPosition(a: { line?: number; column?: number }, b: { line?: number; column?: number }) {
  return (
    (a.line ?? Number.MAX_SAFE_INTEGER) - (b.line ?? Number.MAX_SAFE_INTEGER) ||
    (a.column ?? Number.MAX_SAFE_INTEGER) - (b.column ?? Number.MAX_SAFE_INTEGER)
  );
}

/** One pass of the walk over a parse. */
class Walker {
  readonly marks: UnitMarks;
  readonly references: NameReference[] = [];
  readonly entries: WalkEntry[] = [];
  /** The kinds seen at each as('a'), used to type select('a'). */
  readonly asKinds = new Map<string, State[]>();
  valueCount = 0;
  firstValue: ParseToken | undefined;

  private readonly walked = new Set<ParseNode>();

  constructor(
    private readonly parsed: ParsedQuery,
    private readonly declarations: Declarations,
    private readonly knownAsKinds: ReadonlyMap<string, State[]>,
    private readonly runRegistered: boolean
  ) {
    this.marks = new UnitMarks(parsed);
  }

  walk(): void {
    for (const query of findAll(this.parsed.tree, 'QueryContext')) {
      for (const child of args(query)) {
        if (child.className === 'RootTraversalContext') {
          this.walkRoot(child);
        } else if (child.className === 'TraversalSourceContext') {
          this.walkSource(child);
        }
      }
    }
  }

  // ---- traversals ----

  private walkRoot(root: ParseNode): State {
    const [source, spawn, chain] = args(root);
    if (source) {
      this.walkSource(source);
    }
    let state = UNKNOWN;
    if (spawn) {
      const step = args(spawn)[0];
      if (step) {
        state = this.walkStep(step, UNKNOWN);
      }
    }
    return chain ? this.walkChain(chain, state) : state;
  }

  private walkSource(source: ParseNode): void {
    for (const child of args(source)) {
      if (child.className === 'TraversalSourceContext') {
        this.walkSource(child);
      } else if (child.className === 'TraversalSourceSelfMethodContext') {
        const step = args(child)[0];
        if (step) {
          this.walkStep(step, UNKNOWN);
        }
      }
    }
  }

  private walkChain(chain: ParseNode, input: State): State {
    let state = input;
    for (const step of chainSteps(chain)) {
      state = this.walkStep(step, state);
    }
    return state;
  }

  /** Walks a nested or terminated traversal once; returns the kind it ends with. */
  private walkNested(node: ParseNode, input: State): State {
    if (this.walked.has(node)) {
      return UNKNOWN;
    }
    this.walked.add(node);
    if (node.className === 'TerminatedTraversalContext') {
      const root = args(node).find(child => child.className === 'RootTraversalContext');
      return root ? this.walkRoot(root) : UNKNOWN;
    }
    const chain = chainOf(node);
    const start: State = { kind: input.kind, parent: input.parent, labels: input.labels };
    return chain ? this.walkChain(chain, start) : start;
  }

  private walkNestedUnder(node: ParseNode, input: State): void {
    for (const nested of nestedUnder(node)) {
      this.walkNested(nested, input);
    }
  }

  // ---- steps ----

  private walkStep(node: ParseNode, input: State): State {
    const step = stepName(node);
    const outcome = this.classifyStep(node, step, input);
    this.walkNestedUnder(node, outcome.nestedInput ?? input);
    return this.next(node, step, input, outcome);
  }

  /** The state after a step. */
  private next(node: ParseNode, step: string, input: State, outcome: StepOutcome): State {
    let kind: Kind;
    let parent: ElementKind = 'unknown';
    if (outcome.kind) {
      kind = outcome.kind.kind;
      parent = outcome.kind.parent;
    } else if (VERTEX_STEPS.has(step)) {
      kind = 'vertex';
    } else if (EDGE_STEPS.has(step)) {
      kind = 'edge';
    } else if (step === 'properties') {
      kind = 'property';
      parent = elementOf(input);
    } else if (step === 'label') {
      kind = 'label';
      parent = elementOf(input);
    } else if (FILTER_STEPS.has(step) || KIND_ONLY_STEPS.has(step)) {
      kind = input.kind;
      parent = input.parent;
    } else {
      kind = 'unknown';
    }

    const filter = FILTER_STEPS.has(step);
    const labels =
      outcome.labels !== undefined
        ? outcome.labels || undefined
        : filter
          ? input.labels
          : undefined;
    const state: {
      kind: Kind;
      parent: ElementKind;
      labels?: readonly string[];
      fromValues?: boolean;
      modulated?: State['modulated'];
      labelChoose?: State;
    } = { kind, parent };
    if (labels) {
      state.labels = labels;
    }
    if (step === 'values' || (filter && input.fromValues)) {
      state.fromValues = true;
    }
    state.modulated =
      step === 'by' ? input.modulated : { step, input, strings: stringsUnder(node).length > 0 };
    if (outcome.labelChoose) {
      state.labelChoose = outcome.labelChoose;
    } else if (step === 'option' && input.labelChoose) {
      state.labelChoose = input.labelChoose;
    }
    return state;
  }

  private classifyStep(node: ParseNode, step: string, input: State): StepOutcome {
    const a = args(node);
    const name = node.className;

    if (VALUE_STEPS.has(name)) {
      a.forEach(arg => this.value(arg));
      return {};
    }
    if (DECLARING_STEPS.has(name)) {
      if (name === 'TraversalMethod_asContext') {
        for (const literal of stringsUnder(node)) {
          const key = decodeStringLiteral(firstToken(literal)!.text);
          const kinds = this.asKinds.get(key) ?? [];
          kinds.push(input);
          this.asKinds.set(key, kinds);
        }
      }
      a.forEach(arg => this.marks.mark(arg, UnitClass.DECLARED));
      return {};
    }

    switch (name) {
      // edge labels
      case 'TraversalMethod_outContext':
      case 'TraversalMethod_inContext':
      case 'TraversalMethod_bothContext':
      case 'TraversalMethod_outEContext':
      case 'TraversalMethod_inEContext':
      case 'TraversalMethod_bothEContext':
      case 'TraversalMethod_toEContext':
      case 'TraversalMethod_to_Direction_StringContext':
        for (const arg of a
          .filter(n => n.className === 'StringNullableArgumentVarargsContext')
          .flatMap(args)) {
          this.name(arg, UnitClass.LOOK_UP, { as: 'label', kind: 'edge', rule: 'schema', step });
        }
        return {};

      // labels of the current kind
      case 'TraversalMethod_hasLabel_String_StringContext': {
        const list = [a[0], ...(a[1] ? args(a[1]) : [])].filter((n): n is ParseNode => !!n);
        list.forEach(arg => this.label(arg, UnitClass.LOOK_UP, input, step));
        return { labels: this.literalNames(list) };
      }
      case 'TraversalMethod_hasLabel_PContext':
        return { labels: this.labelPredicate(a[0], input, step) };
      case 'TraversalMethod_hasLabel_TraversalContext':
        this.computed(a[0], 'label');
        return {};
      case 'TraversalMethod_has_T_ObjectContext':
      case 'TraversalMethod_has_T_PContext':
      case 'TraversalMethod_has_T_TraversalContext':
        return this.hasT(name, a, input, step);

      // property keys of the current kind
      case 'TraversalMethod_has_StringContext':
      case 'TraversalMethod_hasNotContext':
        this.key(a[0], UnitClass.LOOK_UP, input, step);
        return {};
      case 'TraversalMethod_has_String_ObjectContext':
        this.key(a[0], UnitClass.LOOK_UP, input, step);
        this.propertyValue(a[1]);
        return {};
      case 'TraversalMethod_has_String_PContext':
        this.key(a[0], UnitClass.LOOK_UP, input, step);
        this.valuePredicate(a[1], true);
        return {};
      case 'TraversalMethod_has_String_TraversalContext':
        this.key(a[0], UnitClass.LOOK_UP, input, step);
        return {};
      case 'TraversalMethod_has_String_String_ObjectContext':
      case 'TraversalMethod_has_String_String_PContext':
      case 'TraversalMethod_has_String_String_TraversalContext': {
        this.label(a[0], UnitClass.LOOK_UP, input, step);
        const labels = this.literalNames(a[0] ? [a[0]] : []);
        this.key(a[1], UnitClass.LOOK_UP, labels ? { ...input, labels } : input, step);
        if (name === 'TraversalMethod_has_String_String_ObjectContext') {
          this.propertyValue(a[2]);
        } else if (name === 'TraversalMethod_has_String_String_PContext') {
          this.valuePredicate(a[2], true);
        }
        return { labels };
      }
      case 'TraversalMethod_hasKey_String_StringContext': {
        const list = [a[0], ...(a[1] ? args(a[1]) : [])].filter((n): n is ParseNode => !!n);
        list.forEach(arg => this.keyTest(arg, input, step));
        return {};
      }
      case 'TraversalMethod_hasKey_PContext':
        this.keyTestPredicate(a[0], input, step);
        return {};
      case 'TraversalMethod_hasKey_TraversalContext':
        this.computed(a[0], 'property key');
        return {};
      case 'TraversalMethod_valuesContext':
      case 'TraversalMethod_propertiesContext':
      case 'TraversalMethod_elementMapContext':
      case 'TraversalMethod_propertyMapContext':
      case 'TraversalMethod_valueMap_StringContext':
      case 'TraversalMethod_valueMap_boolean_StringContext':
        for (const arg of a
          .filter(n => n.className === 'StringNullableLiteralVarargsContext')
          .flatMap(args)) {
          this.key(arg, UnitClass.LOOK_UP, input, step);
        }
        return {};

      // ids and property values
      case 'TraversalMethod_hasId_Object_ObjectContext':
      case 'TraversalMethod_hasValue_Object_ObjectContext':
      case 'TraversalMethod_VContext':
      case 'TraversalMethod_EContext':
      case 'TraversalSourceSpawnMethod_VContext':
      case 'TraversalSourceSpawnMethod_EContext':
        for (const arg of a.flatMap(n =>
          n.className === 'GenericArgumentVarargsContext' ? args(n) : [n]
        )) {
          this.propertyValue(arg);
        }
        return {};
      case 'TraversalMethod_hasId_PContext':
      case 'TraversalMethod_hasValue_PContext':
        this.valuePredicate(a[0], true);
        return {};
      case 'TraversalMethod_is_ObjectContext':
        if (input.kind === 'label') {
          this.label(a[0], UnitClass.LOOK_UP, { kind: input.parent, parent: 'unknown' }, step);
        } else if (input.fromValues) {
          this.propertyValue(a[0]);
        } else {
          this.value(a[0]);
        }
        return {};
      case 'TraversalMethod_is_PContext':
        if (input.kind === 'label') {
          this.labelPredicate(a[0], { kind: input.parent, parent: 'unknown' }, step);
        } else {
          this.valuePredicate(a[0], !!input.fromValues);
        }
        return {};

      // labels the query adds or drops
      case 'TraversalMethod_addLabel_StringContext':
      case 'TraversalMethod_dropLabel_StringContext': {
        const cls = name === 'TraversalMethod_addLabel_StringContext' ? 2 : 1;
        a.flatMap(args).forEach(arg => this.label(arg, cls, input, step));
        return {};
      }
      case 'TraversalMethod_addLabel_TraversalContext':
      case 'TraversalMethod_dropLabel_TraversalContext':
        a.forEach(arg => this.computed(arg, 'label'));
        return {};
      case 'TraversalMethod_addV_StringContext':
      case 'TraversalSourceSpawnMethod_addV_StringContext':
      case 'TraversalMethod_addE_StringContext':
      case 'TraversalSourceSpawnMethod_addEContext': {
        const kind = step === 'addV' ? 'vertex' : 'edge';
        const list = a.flatMap(n =>
          n.className === 'StringArgumentVarargsContext' ? args(n) : [n]
        );
        list.forEach(arg =>
          this.name(arg, UnitClass.NEW_NAME, { as: 'label', kind, rule: 'schema', step })
        );
        return { labels: this.literalNames(list) };
      }

      // writes
      case 'TraversalMethod_property_Cardinality_Object_Object_ObjectContext':
      case 'TraversalMethod_property_Object_Object_ObjectContext':
      case 'TraversalMethod_property_Cardinality_Object_TraversalContext':
      case 'TraversalMethod_property_Object_TraversalContext':
        this.property(a, input, step);
        return {};
      case 'TraversalMethod_property_Cardinality_ObjectContext':
      case 'TraversalMethod_property_ObjectContext':
        a.filter(n => n.className === 'TraversalCardinalityContext').forEach(n => this.value(n));
        this.map(a[a.length - 1], UnitClass.NEW_NAME, input, step, input.kind === 'property');
        return {};
      case 'TraversalMethod_mergeV_MapContext':
      case 'TraversalSourceSpawnMethod_mergeV_MapContext':
      case 'TraversalMethod_mergeE_MapContext':
      case 'TraversalSourceSpawnMethod_mergeE_MapContext': {
        const kind: ElementKind = step === 'mergeV' ? 'vertex' : 'edge';
        return { labels: this.map(a[0], UnitClass.LOOK_UP, { kind, parent: 'unknown' }, step) };
      }
      case 'TraversalMethod_option_Merge_MapContext':
      case 'TraversalMethod_option_Merge_Map_CardinalityContext': {
        const merge = a[0] ? lastTerminalText(a[0]) : '';
        if (merge === 'outV' || merge === 'inV') {
          this.map(a[1], UnitClass.LOOK_UP, { kind: 'vertex', parent: 'unknown' }, step);
        } else {
          this.map(a[1], UnitClass.NEW_NAME, input, step);
        }
        if (a[2]) {
          this.value(a[2]);
        }
        return {};
      }

      // choose(label()).option(v, …)
      case 'TraversalMethod_choose_FunctionContext':
        return a[0] && classify(a[0]).type === 'T' && lastTerminalText(a[0]) === 'label'
          ? { labelChoose: input }
          : {};
      case 'TraversalMethod_choose_TraversalContext': {
        const chain = a[0] ? chainOf(a[0]) : undefined;
        const steps = chain ? chainSteps(chain) : [];
        return steps.length === 1 && steps[0]!.className === 'TraversalMethod_labelContext'
          ? { labelChoose: input }
          : {};
      }
      case 'TraversalMethod_option_Object_TraversalContext': {
        const choose = input.labelChoose;
        if (choose && a[0] && classify(a[0]).type === 'string') {
          this.label(a[0], UnitClass.LOOK_UP, choose, step);
        } else {
          this.value(a[0]);
        }
        return choose ? { nestedInput: choose } : {};
      }
      case 'TraversalMethod_option_TraversalContext':
      case 'TraversalMethod_option_Merge_TraversalContext':
        return input.labelChoose ? { nestedInput: input.labelChoose } : {};

      // by()
      case 'TraversalMethod_by_StringContext':
      case 'TraversalMethod_by_String_ComparatorContext':
        this.by(a[0], input, step);
        return input.modulated ? { nestedInput: input.modulated.input } : {};
      case 'TraversalMethod_by_TraversalContext':
      case 'TraversalMethod_by_Traversal_ComparatorContext':
        return input.modulated ? { nestedInput: input.modulated.input } : {};

      // declared names and their uses
      case 'TraversalSourceSelfMethod_withSideEffectContext':
        this.marks.mark(a[0]!, UnitClass.DECLARED);
        this.value(a[1]);
        return {};
      case 'TraversalMethod_repeat_String_TraversalContext':
        this.marks.mark(a[0]!, UnitClass.DECLARED);
        return this.repeat(a[1], input);
      case 'TraversalMethod_repeat_TraversalContext':
        return this.repeat(a[0], input);
      case 'TraversalMethod_loops_StringContext': {
        const loop = a[0] ? classify(a[0]) : undefined;
        if (
          loop?.type === 'string' &&
          this.declarations.loops.has(decodeStringLiteral(loop.token.text))
        ) {
          this.marks.mark(a[0]!, UnitClass.DECLARED);
        } else {
          this.unverified(a[0], step, 'loop name not declared in this query');
        }
        return {};
      }
      case 'TraversalMethod_select_StringContext':
      case 'TraversalMethod_select_String_String_StringContext':
      case 'TraversalMethod_select_Pop_StringContext':
      case 'TraversalMethod_select_Pop_String_String_StringContext': {
        const keys = a
          .filter(n => n.className !== 'TraversalPopContext')
          .flatMap(n => (n.className === 'StringNullableLiteralVarargsContext' ? args(n) : [n]));
        keys.forEach(arg => this.use(arg, step));
        const only = keys.length === 1 ? classify(keys[0]!) : undefined;
        return only?.type === 'string'
          ? { kind: this.selectKind(decodeStringLiteral(only.token.text)) }
          : {};
      }
      case 'TraversalMethod_capContext':
      case 'TraversalMethod_dedup_StringContext':
      case 'TraversalMethod_dedup_Scope_StringContext':
        a.flatMap(n =>
          n.className === 'StringNullableLiteralVarargsContext'
            ? args(n)
            : n.className === 'TraversalScopeContext'
              ? []
              : [n]
        ).forEach(arg => this.use(arg, step));
        return {};
      case 'TraversalMethod_where_String_PContext':
        this.use(a[0], step);
        this.wherePredicate(a[1], step);
        return {};
      case 'TraversalMethod_where_PContext':
        this.wherePredicate(a[0], step);
        return {};
      case 'TraversalMethod_from_StringContext':
      case 'TraversalMethod_to_StringContext': {
        const label = a[0] ? classify(a[0]) : undefined;
        if (label?.type === 'string' && this.declared(decodeStringLiteral(label.token.text))) {
          this.marks.mark(a[0]!, UnitClass.DECLARED);
        } else {
          this.unverified(a[0], step, 'step label not declared in this query');
        }
        return {};
      }

      // strings inside strings
      case 'TraversalMethod_format_StringContext':
        this.format(a[0]);
        return {};
      case 'TraversalMethod_match_stringContext':
      case 'TraversalMethod_match_string_mapContext':
      case 'TraversalSourceSpawnMethod_match_stringContext':
      case 'TraversalSourceSpawnMethod_match_string_mapContext':
        this.marks.mark(a[0]!, UnitClass.UNVERIFIED, {
          what: 'the query string of match()',
          reason: 'its contents are another query language and are not parsed',
        });
        a.slice(1).forEach(arg => this.value(arg));
        return {};

      // strategy configuration
      case 'TraversalSourceSelfMethod_withStrategiesContext':
        for (const configuration of findAll(node, 'ConfigurationContext')) {
          args(configuration)
            .filter(n => n.className === 'GenericArgumentContext')
            .forEach(arg => this.value(arg));
        }
        return {};
    }
    return {};
  }

  // ---- argument rules ----

  private argumentOf(step: string): string {
    return step ? `argument of ${step}()` : 'argument of the query';
  }

  private variableReason(name: string): string {
    return this.runRegistered
      ? `variable '${name}': not checked; ${TOOL_NAMES.RUN_GREMLIN_QUERY} passes no parameters, so bind it or replace it with a literal before running`
      : `variable '${name}': not checked`;
  }

  private unverified(node: ParseNode | undefined, step: string, reason: string): void {
    if (node && NESTED.has(node.className)) {
      this.entryAt(node, this.argumentOf(step), reason);
    } else if (node) {
      this.marks.mark(node, UnitClass.UNVERIFIED, { what: this.argumentOf(step), reason });
    }
  }

  /** An entry at the first token of a node, without marking it (used for nested traversals). */
  private entryAt(node: ParseNode, what: string, reason: string): void {
    const at = firstToken(node);
    this.entries.push({ what, reason, ...(at ? { line: at.line, column: at.column } : {}) });
  }

  private computed(node: ParseNode | undefined, what: string): void {
    if (node) {
      this.entryAt(node, what, COMPUTED);
    }
  }

  /** A schema name in a look-up or new-name position. */
  private name(node: ParseNode | undefined, cls: 1 | 2, template: ReferenceTemplate): void {
    if (!node) {
      return;
    }
    const arg = classify(node);
    if (arg.type === 'variable') {
      this.unverified(node, template.step, this.variableReason(arg.name));
    } else if (arg.type === 'null') {
      if (arg.unit) {
        this.unverified(node, template.step, NULL_NAME);
      }
    } else if (arg.type !== 'nested') {
      this.marks.mark(node, cls, template);
    }
  }

  private template(
    as: 'label' | 'property_key',
    kind: ElementKind,
    step: string,
    labels?: readonly string[]
  ): ReferenceTemplate {
    return labels ? { as, kind, rule: 'schema', labels, step } : { as, kind, rule: 'schema', step };
  }

  /** A label of the current kind; after properties() a property key of the parent kind. */
  private label(node: ParseNode | undefined, cls: 1 | 2, state: State, step: string): void {
    if (state.kind === 'property') {
      this.name(node, cls, this.template('property_key', state.parent, step));
    } else {
      this.name(node, cls, this.template('label', elementOf(state), step));
    }
  }

  /** A property key of the current kind; after properties() a meta-property key. */
  private key(node: ParseNode | undefined, cls: 1 | 2, state: State, step: string): void {
    if (state.kind === 'property') {
      this.metaKey(node, state.parent, step);
    } else {
      this.name(node, cls, this.template('property_key', elementOf(state), step, state.labels));
    }
  }

  /** A key under the map-key rule: it may name a key of an earlier step's map. */
  private mapKey(node: ParseNode | undefined, step: string): void {
    this.name(node, UnitClass.LOOK_UP, {
      as: 'property_key',
      kind: 'unknown',
      rule: 'map_key',
      step,
    });
  }

  /** A meta-property key: one entry per string token. */
  private metaKey(node: ParseNode | undefined, parent: ElementKind, step: string): void {
    if (!node) {
      return;
    }
    const arg = classify(node);
    if (arg.type !== 'string') {
      this.name(node, UnitClass.LOOK_UP, this.template('property_key', parent, step));
      return;
    }
    this.marks.mark(node, UnitClass.UNVERIFIED);
    const key = decodeStringLiteral(arg.token.text);
    this.entries.push({
      what: `meta-property key '${key}'`,
      as: 'meta-property key',
      name: key,
      line: arg.token.line,
      column: arg.token.column,
      reason:
        parent === 'edge'
          ? 'edge properties have no meta-properties; the schema cannot check it'
          : 'the schema does not list meta-properties',
    });
  }

  /** hasKey('k') and has(T.key, 'k'): keys of the parent kind after properties(). */
  private keyTest(node: ParseNode | undefined, state: State, step: string): void {
    if (state.kind === 'property') {
      this.name(node, UnitClass.LOOK_UP, this.template('property_key', state.parent, step));
    } else {
      this.unverified(node, step, NOT_A_PROPERTY);
    }
  }

  private keyTestPredicate(node: ParseNode | undefined, state: State, step: string): void {
    if (state.kind === 'property') {
      this.namePredicate(node, this.template('property_key', state.parent, step));
    } else {
      this.unverified(node, step, NOT_A_PROPERTY);
    }
  }

  private hasT(name: string, a: ParseNode[], input: State, step: string): StepOutcome {
    const t = a[0] ? lastTerminalText(a[0]) : '';
    const value = a[1];
    const nested = value ? classify(value).type === 'nested' : false;
    if (t === 'label') {
      if (name === 'TraversalMethod_has_T_TraversalContext' || nested) {
        this.computed(value, 'label');
        return {};
      }
      if (name === 'TraversalMethod_has_T_PContext') {
        return { labels: this.labelPredicate(value, input, step) };
      }
      this.label(value, UnitClass.LOOK_UP, input, step);
      return { labels: this.literalNames(value ? [value] : []) };
    }
    if (t === 'key') {
      if (name === 'TraversalMethod_has_T_TraversalContext' || nested) {
        this.computed(value, 'property key');
      } else if (name === 'TraversalMethod_has_T_PContext') {
        this.keyTestPredicate(value, input, step);
      } else {
        this.keyTest(value, input, step);
      }
      return {};
    }
    // T.id and T.value: values
    if (name === 'TraversalMethod_has_T_PContext') {
      this.valuePredicate(value, true);
    } else if (name === 'TraversalMethod_has_T_ObjectContext') {
      this.propertyValue(value);
    }
    return {};
  }

  /** The decoded names of plain string arguments, or false when any argument is not one. */
  private literalNames(nodes: readonly ParseNode[]): readonly string[] | false {
    const names: string[] = [];
    for (const node of nodes) {
      const arg = classify(node);
      if (arg.type !== 'string') {
        return false;
      }
      names.push(decodeStringLiteral(arg.token.text));
    }
    return names.length > 0 ? names : false;
  }

  /** The specific predicates of a traversalPredicate, through and(), or() and negate(). */
  private predicates(node: ParseNode | undefined): ParseNode[] {
    if (!node) {
      return [];
    }
    if (node.className !== 'TraversalPredicateContext') {
      return [node];
    }
    return args(node).flatMap(child => this.predicates(child));
  }

  /** The literal arguments of one predicate. */
  private predicateArgs(predicate: ParseNode): ParseNode[] {
    return args(predicate).flatMap(n =>
      n.className === 'GenericArgumentVarargsContext' ? args(n) : [n]
    );
  }

  /** A predicate over names: eq, neq, within and without literals are names; others unverified. */
  private namePredicate(node: ParseNode | undefined, template: ReferenceTemplate): void {
    for (const predicate of this.predicates(node)) {
      if (NAME_PREDICATES.has(predicate.className)) {
        this.predicateArgs(predicate).forEach(arg => this.name(arg, UnitClass.LOOK_UP, template));
      } else {
        this.unverified(predicate, template.step, STATIC_PREDICATE);
      }
    }
  }

  /** A predicate over labels; returns the labels its eq and within literals fix. */
  private labelPredicate(
    node: ParseNode | undefined,
    state: State,
    step: string
  ): readonly string[] | false {
    const template =
      state.kind === 'property'
        ? this.template('property_key', state.parent, step)
        : this.template('label', elementOf(state), step);
    this.namePredicate(node, template);
    const predicates = this.predicates(node);
    if (predicates.length !== 1 || !FIXING_PREDICATES.has(predicates[0]!.className)) {
      return false;
    }
    return this.literalNames(this.predicateArgs(predicates[0]!));
  }

  /** where(P) and where('a', P): declared names, else the map-key rule; other literals values. */
  private wherePredicate(node: ParseNode | undefined, step: string): void {
    for (const predicate of this.predicates(node)) {
      for (const arg of this.predicateArgs(predicate)) {
        if (classify(arg).type === 'string') {
          this.use(arg, step);
        } else {
          this.value(arg);
        }
      }
    }
  }

  /** A use of a declared name: class 3 when declared, else the map-key rule. */
  private use(node: ParseNode | undefined, step: string): void {
    if (!node) {
      return;
    }
    const arg = classify(node);
    if (arg.type === 'string' && this.declared(decodeStringLiteral(arg.token.text))) {
      this.marks.mark(node, UnitClass.DECLARED);
    } else {
      this.mapKey(node, step);
    }
  }

  private declared(name: string): boolean {
    return this.declarations.sources.has(name);
  }

  /** select('a'): the kind of its as('a') steps when they all agree. */
  private selectKind(name: string): State {
    const sources = this.declarations.sources.get(name);
    const kinds = this.knownAsKinds.get(name);
    if (!sources || sources.size !== 1 || !sources.has('as') || !kinds || kinds.length === 0) {
      return UNKNOWN;
    }
    const first = kinds[0]!;
    if (first.kind === 'unknown' || !kinds.every(kind => sameKind(kind, first))) {
      return UNKNOWN;
    }
    return { kind: first.kind, parent: first.parent };
  }

  private by(node: ParseNode | undefined, input: State, step: string): void {
    const modulated = input.modulated;
    if (modulated && BY_KEY_STEPS.has(modulated.step)) {
      const dedupLabels = modulated.step === 'dedup' && modulated.strings;
      const of = modulated.input;
      if (!dedupLabels && (of.kind === 'vertex' || of.kind === 'edge')) {
        this.name(node, UnitClass.LOOK_UP, this.template('property_key', of.kind, step, of.labels));
        return;
      }
      if (!dedupLabels && of.kind === 'property') {
        this.metaKey(node, of.parent, step);
        return;
      }
    }
    this.mapKey(node, step);
  }

  private repeat(body: ParseNode | undefined, input: State): StepOutcome {
    if (!body) {
      return {};
    }
    const out = this.walkNested(body, input);
    return { kind: sameKind(out, input) ? { kind: input.kind, parent: input.parent } : UNKNOWN };
  }

  /** property(k, v, …) and property(cardinality, k, v, …). */
  private property(a: ParseNode[], input: State, step: string): void {
    let rest = a;
    if (rest[0]?.className === 'TraversalCardinalityContext') {
      this.value(rest[0]);
      rest = rest.slice(1);
    }
    const [key, value, varargs] = rest;
    if (key) {
      const arg = classify(key);
      if (arg.type === 'string') {
        this.key(key, UnitClass.NEW_NAME, input, step);
      } else if (arg.type === 'variable') {
        this.unverified(key, step, this.variableReason(arg.name));
      } else if (!(arg.type === 'T' && arg.t === 'id')) {
        this.unverified(key, step, NOT_A_STRING_KEY);
      }
    }
    if (value) {
      this.propertyValue(value);
    }
    const parent = input.kind === 'property' ? input.parent : elementOf(input);
    (varargs ? args(varargs) : []).forEach((arg, index) => {
      if (index % 2 === 1) {
        this.propertyValue(arg);
        return;
      }
      const meta = classify(arg);
      if (meta.type === 'string') {
        this.metaKey(arg, parent, step);
      } else if (meta.type === 'variable') {
        this.unverified(arg, step, this.variableReason(meta.name));
      } else {
        this.unverified(arg, step, NOT_A_STRING_KEY);
      }
    });
  }

  /**
   * A map of property keys and values. Keys are look-ups or new names of the state's kind;
   * the value of a T.label entry is a label. Returns the labels the T.label entries fix.
   */
  private map(
    node: ParseNode | undefined,
    cls: 1 | 2,
    state: State,
    step: string,
    meta = false
  ): readonly string[] | false {
    if (!node) {
      return false;
    }
    const arg = classify(node);
    if (arg.type === 'variable') {
      this.unverified(node, step, this.variableReason(arg.name));
      return false;
    }
    let literal: ParseNode | null = node;
    while (literal && literal.className !== 'GenericMapLiteralContext') {
      literal = literal.getChildCount() === 1 ? literal.getChild(0) : null;
    }
    if (!literal) {
      this.value(node);
      return false;
    }
    const entries = args(literal).filter(n => n.className === 'MapEntryContext');
    const kind = elementOf(state);
    const labels: string[] = [];
    let fixed = true;
    const keyed = entries.map(entry => {
      const [key, value] = args(entry);
      return { key: key!, value, form: this.mapKeyForm(key!) };
    });
    for (const { key, value, form } of keyed) {
      if (form !== 'label') {
        continue;
      }
      this.marks.mark(key, UnitClass.VALUE);
      this.name(value, cls, this.template('label', kind, step));
      const names = value ? this.literalNames([value]) : false;
      if (names) {
        labels.push(...names);
      } else {
        fixed = false;
      }
    }
    const keyLabels = fixed && labels.length > 0 ? labels : state.labels;
    for (const { key, value, form } of keyed) {
      if (form === 'label') {
        continue;
      }
      if (form === 'name') {
        if (meta) {
          this.metaKey(key, state.parent, step);
        } else {
          this.name(key, cls, this.template('property_key', kind, step, keyLabels));
        }
      } else if (form === 'value') {
        this.marks.mark(key, UnitClass.VALUE);
      } else {
        this.marks.mark(key, UnitClass.UNVERIFIED, {
          what: this.argumentOf(step),
          reason: NOT_A_STRING_KEY,
        });
      }
      this.propertyValue(value);
    }
    return fixed && labels.length > 0 ? labels : false;
  }

  /** How a map key is read. */
  private mapKeyForm(key: ParseNode): 'label' | 'name' | 'value' | 'unverified' {
    const kids = children(key);
    const inner = kids[0]?.symbol?.text === '(' ? kids[1] : kids[0];
    switch (inner?.className) {
      case 'TraversalTContext':
      case 'TraversalTLongContext': {
        const t = lastTerminalText(inner);
        return t === 'label' ? 'label' : t === 'id' ? 'value' : 'unverified';
      }
      case 'TraversalDirectionContext':
      case 'TraversalDirectionLongContext':
        return 'value';
      case 'StringLiteralContext':
      case 'KeywordContext':
      case 'NakedKeyContext':
        return 'name';
      default:
        return 'unverified';
    }
  }

  /** format('…%{k}…'): one map-key reference per `%{k}`, else a value. */
  private format(node: ParseNode | undefined): void {
    if (!node) {
      return;
    }
    const token = firstToken(node)!;
    const found = [...token.text.matchAll(/%\{([^}]*)\}/g)];
    if (found.length === 0) {
      this.marks.mark(node, UnitClass.VALUE);
      return;
    }
    this.marks.mark(node, UnitClass.LOOK_UP);
    for (const match of found) {
      this.references.push({
        token: token.tokenIndex,
        cls: 'look_up',
        as: 'property_key',
        kind: 'unknown',
        rule: 'map_key',
        name: match[1]!,
        line: token.line,
        column: token.column + match.index! + 2,
        step: 'format',
      });
    }
  }

  // ---- values ----

  private value(node: ParseNode | undefined): void {
    // a nested traversal is walked on its own; marking it here would classify its units twice
    if (node && !NESTED.has(node.className)) {
      this.marks.mark(node, UnitClass.VALUE);
    }
  }

  /** A value in a property or id position: marked and counted for the value-types entry. */
  private propertyValue(node: ParseNode | undefined): void {
    if (!node) {
      return;
    }
    this.value(node);
    if (classify(node).type !== 'nested') {
      this.count(node);
    }
  }

  private valuePredicate(node: ParseNode | undefined, counted: boolean): void {
    if (!node) {
      return;
    }
    this.value(node);
    if (!counted) {
      return;
    }
    const visit = (current: ParseNode): void => {
      if (
        current.className === 'GenericArgumentContext' ||
        current.className === 'StringArgumentContext' ||
        current.className === 'GeometryArgumentContext'
      ) {
        if (classify(current).type !== 'nested') {
          this.count(current);
        }
        return;
      }
      for (const child of children(current)) {
        if (!NESTED.has(child.className) && !child.symbol) {
          visit(child);
        }
      }
    };
    visit(node);
  }

  private count(node: ParseNode): void {
    this.valueCount++;
    const at = firstToken(node);
    if (at && (!this.firstValue || byPosition(at, this.firstValue) < 0)) {
      this.firstValue = at;
    }
  }
}

/** What a step handler decides beyond its marks. */
interface StepOutcome {
  /** The kind after the step, when the step decides it itself. */
  kind?: State;
  /** Labels the step fixes; false when it fixes none. */
  labels?: readonly string[] | false;
  /** The input of the step's nested traversals, when not the step's own input. */
  nestedInput?: State;
  /** Set by choose(label()). */
  labelChoose?: State;
}

/**
 * Walks a query that parsed without errors and classifies its units.
 */
export function walkQuery(parsed: ParsedQuery, options: WalkOptions = {}): WalkResult {
  return walkWithMarks(parsed, options).result;
}

/**
 * The walk of {@link walkQuery}, with the marks it left on each unit (for tests that check that
 * every unit is marked exactly once).
 */
export function walkWithMarks(
  parsed: ParsedQuery,
  options: WalkOptions = {}
): { result: WalkResult; marks: UnitMarks } {
  if (parsed.errors.length > 0) {
    throw new Error('walkQuery needs a query that parses without errors');
  }
  const declarations = collectDeclarations(parsed.tree);
  const runRegistered = options.registeredTools?.has(TOOL_NAMES.RUN_GREMLIN_QUERY) ?? false;

  // The first pass learns the kind at each as('a'), which select('a') needs wherever it appears.
  const first = new Walker(parsed, declarations, new Map(), runRegistered);
  first.walk();
  const walker = new Walker(parsed, declarations, first.asKinds, runRegistered);
  walker.walk();

  const references = [...walker.marks.references, ...walker.references].sort(byPosition);
  const unverified: WalkEntry[] = [
    ...walker.marks.unverified,
    ...walker.entries,
    ...completenessPass(parsed, walker.marks),
  ].sort(byPosition);

  const traversals = countTraversals(parsed.tree);
  const result: WalkResult = { references, unverified, traversals, valueCount: walker.valueCount };
  if (traversals > 1) {
    result.note = `${traversals} traversals found; most callers expect one`;
  }
  if (walker.firstValue) {
    result.firstValue = { line: walker.firstValue.line, column: walker.firstValue.column };
  }
  return { result, marks: walker.marks };
}
