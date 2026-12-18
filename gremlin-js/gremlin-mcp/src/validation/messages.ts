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
 * @fileoverview Turns the earliest syntax error of a parse into a short message for the model.
 *
 * ANTLR's own message and its expected-token set are never used: in this grammar nearly every
 * parser error is reported at the start-of-query decision, so the expected set says nothing about
 * the actual mistake.
 */

import { TOOL_NAMES } from '../constants.js';
import { GREMLIN_STEP_NAMES } from '../translator/stepNames.js';
import type { ParsedQuery, ParseToken } from './parse.js';
import { nearMatches } from './similarity.js';

/** The earliest syntax error as the validator reports it; line and column are 1-based. */
export interface SyntaxErrorReport {
  readonly line: number;
  readonly column: number;
  readonly found: string;
  readonly message: string;
  readonly suggestions: readonly string[];
}

/** Tokens whose members are written `<prefix>.<member>`, such as `TextP.containing`. */
const MEMBER_PREFIX_TOKENS = [
  'K_T',
  'K_P',
  'K_TEXTP',
  'K_ORDERU',
  'K_SCOPE',
  'K_COLUMN',
  'K_DIRECTION',
  'K_POP',
  'K_CARDINALITY',
  'K_OPERATOR',
  'K_PICK',
  'K_BARRIERU',
  'K_MERGEU',
  'K_DT',
  'K_GTYPE',
  'K_GEOP',
  'K_IOU',
  'K_WITHOPTOPTIONS',
  'K_CONNECTEDCOMPONENTU',
  'K_PAGERANKU',
  'K_PEERPRESSUREU',
  'K_SHORTESTPATHU',
] as const;

const NO_LAMBDAS =
  'Lambdas are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).';
const NO_CLOSURES =
  'Closures are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).';
const SEARCH_FOR_STEP = ` Search the docs with ${TOOL_NAMES.SEARCH_GREMLIN_DOCS} for a step that does this; newer versions of Gremlin added steps such as concat(), substring() and dateDiff().`;

export interface SyntaxMessageOptions {
  /** The names of the registered tools; texts name search_gremlin_docs only when it is among them. */
  readonly registeredTools?: ReadonlySet<string>;
}

function shown(text: string): string {
  return text.startsWith("'") || text.startsWith('"') ? text : `'${text}'`;
}

/**
 * Describes the earliest syntax error of a parse, or returns undefined when the query parses.
 * `moreErrors` is true when the parse has more than one error.
 */
export function describeSyntaxError(
  parsed: ParsedQuery,
  options: SyntaxMessageOptions = {}
): { error: SyntaxErrorReport; moreErrors: boolean } | undefined {
  const earliest = parsed.errors[0];
  if (!earliest) {
    return undefined;
  }
  const { message, suggestions } = messageFor(parsed, options);
  return {
    error: {
      line: earliest.line,
      column: earliest.column,
      found: earliest.text,
      message,
      suggestions,
    },
    moreErrors: parsed.errors.length > 1,
  };
}

function messageFor(
  parsed: ParsedQuery,
  options: SyntaxMessageOptions
): { message: string; suggestions: string[] } {
  const { errors, tokens, tokenTypes, query } = parsed;
  const earliest = errors[0]!;
  const plain = (message: string) => ({ message, suggestions: [] });
  const searchForStep = options.registeredTools?.has(TOOL_NAMES.SEARCH_GREMLIN_DOCS)
    ? SEARCH_FOR_STEP
    : '';
  const is = (token: ParseToken | undefined, ...names: string[]) =>
    token !== undefined && names.some(name => tokenTypes[name] === token.type);

  if (!earliest.reported) {
    return plain('The query does not parse; the position is approximate.');
  }
  if (errors.some(error => error.source === 'lexer' && error.text.startsWith('->'))) {
    return plain(NO_LAMBDAS + searchForStep);
  }
  if (earliest.source === 'lexer') {
    if (earliest.text.startsWith("'") || earliest.text.startsWith('"')) {
      return plain('A string is not closed, or has a stray quote.');
    }
    return plain(`Unexpected character '${earliest.text.charAt(0)}'.`);
  }
  if (earliest.text === '{') {
    return plain(NO_CLOSURES + searchForStep);
  }
  if (earliest.text === '<EOF>') {
    return plain(
      query.trim() === ''
        ? 'The query is empty.'
        : "The query ends too early; check for a missing ')', ']' or closing quote."
    );
  }

  const index = tokens.findIndex(token => token.start === earliest.offset);
  const offending = index >= 0 ? tokens[index] : undefined;
  const previous = index >= 1 ? tokens[index - 1] : undefined;
  const beforePrevious = index >= 2 ? tokens[index - 2] : undefined;

  if (is(offending, 'Identifier') && is(previous, 'DOT')) {
    if (is(beforePrevious, ...MEMBER_PREFIX_TOKENS)) {
      return plain(`'${offending!.text}' is not a member of ${beforePrevious!.text}.`);
    }
    if (
      is(beforePrevious, 'RPAREN', 'TRAVERSAL_ROOT', 'ANON_TRAVERSAL_ROOT') &&
      !GREMLIN_STEP_NAMES.has(offending!.text)
    ) {
      return {
        message: `'${offending!.text}' is not a Gremlin step.`,
        suggestions: nearMatches(offending!.text, GREMLIN_STEP_NAMES),
      };
    }
  }
  if (index === 0 && !is(offending, 'TRAVERSAL_ROOT')) {
    return plain('A query starts with the traversal source g, for example g.V().');
  }
  const step = index > 0 ? enclosingStep(parsed, index) : undefined;
  if (step !== undefined) {
    return plain(`Unexpected ${shown(earliest.text)} in the arguments of ${step}().`);
  }
  return plain(`Unexpected ${shown(earliest.text)}.`);
}

/**
 * Scans the tokens backwards from `index` for the nearest unmatched '(' and returns the step
 * name before it, or undefined when there is none.
 */
function enclosingStep(parsed: ParsedQuery, index: number): string | undefined {
  const { tokens, tokenTypes } = parsed;
  let depth = 0;
  for (let i = index - 1; i >= 0; i--) {
    const type = tokens[i]!.type;
    if (type === tokenTypes['RPAREN']) {
      depth++;
    } else if (type === tokenTypes['LPAREN']) {
      if (depth > 0) {
        depth--;
        continue;
      }
      const name = tokens[i - 1];
      if (name && isStepNameToken(parsed, name)) {
        return name.text;
      }
      return undefined;
    }
  }
  return undefined;
}

function isStepNameToken(parsed: ParsedQuery, token: ParseToken): boolean {
  return Object.entries(parsed.tokenTypes).some(
    ([name, type]) => type === token.type && (name === 'Identifier' || name.startsWith('K_'))
  );
}
