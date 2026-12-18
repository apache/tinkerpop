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
 * @fileoverview Classifies the steps of a parsed query by their side effects under TinkerPop's semantics, to say
 * whether the query only reads. It describes the steps, not what a provider's implementation of them does.
 */

import type { ParseNode } from './parse.js';

/** Step names by their effect on the graph. A step name belongs to exactly one set. */
export interface SideEffectTable {
  read: ReadonlySet<string>;
  write: ReadonlySet<string>;
  unknown: ReadonlySet<string>;
}

export type ReadOnly = 'yes' | 'no' | 'unknown';

export interface SideEffects {
  readOnly: ReadOnly;
  /** Steps that write, in order of first occurrence. */
  mutating: string[];
  /** Steps whose effects cannot be determined statically, `tx` included, in order of first occurrence. */
  unknownEffects: string[];
  /** Steps in none of the table's sets, in order of first occurrence. */
  unclassified: string[];
}

/** The steps that change the graph or read or write outside it. */
const WRITE = [
  'addV',
  'addE',
  'addLabel',
  'dropLabel',
  'dropLabels',
  'property',
  'drop',
  'mergeV',
  'mergeE',
  'io',
  'read',
  'write',
];

/** Steps that run provider code or change how the traversal is executed. */
const UNKNOWN = [
  'call',
  'withStrategies',
  'withoutStrategies',
  'pageRank',
  'peerPressure',
  'connectedComponent',
  'shortestPath',
];

/** Every other step of the grammar. */
const READ = [
  'E',
  'V',
  'aggregate',
  'all',
  'and',
  'any',
  'as',
  'asBool',
  'asDate',
  'asNumber',
  'asString',
  'barrier',
  'both',
  'bothE',
  'bothV',
  'branch',
  'by',
  'cap',
  'choose',
  'coalesce',
  'coin',
  'combine',
  'concat',
  'conjoin',
  'constant',
  'count',
  'cyclicPath',
  'dateAdd',
  'dateDiff',
  'dedup',
  'difference',
  'discard',
  'disjunct',
  'element',
  'elementMap',
  'emit',
  'explain',
  'fail',
  'filter',
  'flatMap',
  'fold',
  'format',
  'from',
  'group',
  'groupCount',
  'has',
  'hasId',
  'hasKey',
  'hasLabel',
  'hasNext',
  'hasNot',
  'hasValue',
  'id',
  'identity',
  'in',
  'inE',
  'inV',
  'index',
  'inject',
  'intersect',
  'is',
  'iterate',
  'key',
  'lTrim',
  'label',
  'labels',
  'length',
  'limit',
  'local',
  'loops',
  'map',
  'match',
  'math',
  'max',
  'mean',
  'merge',
  'min',
  'next',
  'none',
  'not',
  'option',
  'optional',
  'or',
  'order',
  'otherV',
  'out',
  'outE',
  'outV',
  'path',
  'product',
  'profile',
  'project',
  'properties',
  'propertyMap',
  'rTrim',
  'range',
  'repeat',
  'replace',
  'reverse',
  'sack',
  'sample',
  'select',
  'sideEffect',
  'simplePath',
  'skip',
  'split',
  'subgraph',
  'substring',
  'sum',
  'tail',
  'timeLimit',
  'times',
  'to',
  'toBulkSet',
  'toE',
  'toList',
  'toLower',
  'toSet',
  'toUpper',
  'toV',
  'tree',
  'trim',
  'tryNext',
  'unfold',
  'union',
  'until',
  'value',
  'valueMap',
  'values',
  'where',
  'with',
  'withBulk',
  'withPath',
  'withSack',
  'withSideEffect',
];

export const DEFAULT_SIDE_EFFECT_TABLE: SideEffectTable = {
  read: new Set(READ),
  write: new Set(WRITE),
  unknown: new Set(UNKNOWN),
};

const STEP_RULE =
  /^(traversalMethod|traversalSourceSpawnMethod|traversalSourceSelfMethod|traversalTerminalMethod)_([A-Za-z]+)$/;

/** The transaction outcome; it is in none of the table's sets. */
const TX = 'tx';

/**
 * Classifies every step of the tree, nested and terminated traversals and strategy configuration included.
 * `readOnly` is `no` when any step writes; else `unknown` when any step has unknown effects, is a transaction or
 * is in no set; else `yes`.
 */
export function classifySideEffects(
  parsed: { tree: ParseNode },
  table: SideEffectTable = DEFAULT_SIDE_EFFECT_TABLE
): SideEffects {
  const mutating = new Set<string>();
  const unknownEffects = new Set<string>();
  const unclassified = new Set<string>();

  const visit = (node: ParseNode): void => {
    const rule = node.ruleName;
    if (rule === 'transactionPart') {
      unknownEffects.add(TX);
    } else if (rule !== undefined) {
      const step = STEP_RULE.exec(rule)?.[2];
      if (step !== undefined) {
        if (table.write.has(step)) {
          mutating.add(step);
        } else if (table.unknown.has(step)) {
          unknownEffects.add(step);
        } else if (!table.read.has(step)) {
          unclassified.add(step);
        }
      }
    }
    for (let i = 0; i < node.getChildCount(); i++) {
      const child = node.getChild(i);
      if (child) {
        visit(child);
      }
    }
  };
  visit(parsed.tree);

  const readOnly: ReadOnly =
    mutating.size > 0 ? 'no' : unknownEffects.size > 0 || unclassified.size > 0 ? 'unknown' : 'yes';
  return {
    readOnly,
    mutating: [...mutating],
    unknownEffects: [...unknownEffects],
    unclassified: [...unclassified],
  };
}
