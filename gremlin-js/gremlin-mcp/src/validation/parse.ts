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
 * @fileoverview Parses a query with parseGremlin and hands the validator a small view of the result.
 *
 * This is the only place that converts positions: every column handed on (syntax errors, node
 * token positions, tokens) is 1-based, while parseGremlin reports ANTLR's 0-based column. Lines
 * (already 1-based) and character offsets (0-based) are handed on unchanged.
 */

import { parseGremlin } from 'gremlin/language';
import type { GremlinSyntaxError, GremlinToken } from 'gremlin/language';

/** A token with a 1-based column. */
export type ParseToken = GremlinToken;

/** A syntax error with a 1-based column. */
export type ParseSyntaxError = GremlinSyntaxError;

/** A node of the parse tree. */
export interface ParseNode {
  /** The generated class name, e.g. `TraversalMethod_outContext`, `TerminalNode` or `ErrorNode`. */
  readonly className: string;
  /** The grammar rule name for a rule context (e.g. `traversalMethod_out`), else undefined. */
  readonly ruleName: string | undefined;
  readonly parent: ParseNode | null;
  /** The first token of a rule context, else null. */
  readonly start: ParseToken | null;
  /** The token of a terminal, else null. */
  readonly symbol: ParseToken | null;
  getChildCount(): number;
  getChild(index: number): ParseNode | null;
  getText(): string;
}

/** What the validator reads from a parse. */
export interface ParsedQuery {
  readonly query: string;
  readonly tree: ParseNode;
  /** Sorted by offset; empty when the query parses. */
  readonly errors: readonly ParseSyntaxError[];
  /** Default-channel tokens, EOF included. */
  readonly tokens: readonly ParseToken[];
  /** Symbolic token name to token type, plus `EOF: -1`. */
  readonly tokenTypes: Readonly<Record<string, number>>;
}

interface RawToken {
  readonly type: number;
  readonly text: string | undefined;
  readonly start: number;
  readonly line: number;
  readonly column: number;
  readonly tokenIndex: number;
}

interface RawTree {
  readonly parent: RawTree | null;
  readonly ruleIndex?: number;
  readonly start?: RawToken | null;
  readonly symbol?: RawToken;
  getChildCount(): number;
  getChild(index: number): RawTree | null;
  getText(): string;
}

function toToken(token: RawToken): ParseToken {
  return {
    type: token.type,
    text: token.text ?? (token.type === -1 ? '<EOF>' : ''),
    start: token.start,
    line: token.line,
    column: token.column + 1,
    tokenIndex: token.tokenIndex,
  };
}

class TreeNode implements ParseNode {
  readonly className: string;
  readonly ruleName: string | undefined;
  readonly start: ParseToken | null;
  readonly symbol: ParseToken | null;

  constructor(
    private readonly raw: RawTree,
    private readonly view: TreeView
  ) {
    this.className = raw.constructor.name;
    this.ruleName = raw.ruleIndex === undefined ? undefined : view.ruleNames[raw.ruleIndex];
    this.start = raw.ruleIndex !== undefined && raw.start ? toToken(raw.start) : null;
    this.symbol = raw.symbol ? toToken(raw.symbol) : null;
  }

  get parent(): ParseNode | null {
    return this.raw.parent ? this.view.node(this.raw.parent) : null;
  }

  getChildCount(): number {
    return this.raw.getChildCount();
  }

  getChild(index: number): ParseNode | null {
    const child = this.raw.getChild(index);
    return child ? this.view.node(child) : null;
  }

  getText(): string {
    return this.raw.getText();
  }
}

/** Wraps each raw node once, so a node has one identity for the whole parse. */
class TreeView {
  private readonly nodes = new Map<RawTree, ParseNode>();

  constructor(readonly ruleNames: readonly string[]) {}

  node(raw: RawTree): ParseNode {
    let wrapped = this.nodes.get(raw);
    if (!wrapped) {
      wrapped = new TreeNode(raw, this);
      this.nodes.set(raw, wrapped);
    }
    return wrapped;
  }
}

/**
 * Parses a Gremlin query and returns its tree, errors and tokens with 1-based columns.
 */
export function parseQuery(query: string): ParsedQuery {
  const result = parseGremlin(query);
  const view = new TreeView(result.ruleNames);
  return {
    query,
    tree: view.node(result.tree as unknown as RawTree),
    errors: result.errors.map(error => ({ ...error, column: error.column + 1 })),
    tokens: result.tokens.map(token => ({ ...token, column: token.column + 1 })),
    tokenTypes: result.tokenTypes,
  };
}
