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
 * @fileoverview Tests for the parse adapter and the syntax error messages of the validator.
 */

import { describe, it, expect } from '@jest/globals';
import { parseQuery, type ParsedQuery } from '../src/validation/parse.js';
import { describeSyntaxError, type SyntaxErrorReport } from '../src/validation/messages.js';
import { nearMatches } from '../src/validation/similarity.js';

const symbolicNames = Object.keys(parseQuery('g.V()').tokenTypes);

function expectNoGrammarTerms(message: string): void {
  expect(message).not.toContain('Expected one of');
  expect(message).not.toContain('EmptyStringLiteral');
  expect(message).not.toMatch(/\bK_/);
  for (const name of symbolicNames) {
    expect(message).not.toMatch(new RegExp(`\\b${name}\\b`));
  }
}

function report(
  parsed: ParsedQuery,
  registeredTools?: ReadonlySet<string>
): { error: SyntaxErrorReport; moreErrors: boolean } {
  const described = describeSyntaxError(parsed, { registeredTools });
  expect(described).toBeDefined();
  expectNoGrammarTerms(described!.error.message);
  return described!;
}

function errorOf(query: string, registeredTools?: ReadonlySet<string>): SyntaxErrorReport {
  return report(parseQuery(query), registeredTools).error;
}

const WITH_DOCS_SEARCH: ReadonlySet<string> = new Set([
  'validate_gremlin_query',
  'search_gremlin_docs',
]);
const WITHOUT_DOCS_SEARCH: ReadonlySet<string> = new Set(['validate_gremlin_query']);
const SEARCH_FOR_STEP =
  ' Search the docs with search_gremlin_docs for a step that does this; newer versions of Gremlin added ' +
  'steps such as concat(), substring() and dateDiff().';

describe('parse adapter', () => {
  it('reports 1-based columns for syntax errors', () => {
    const parsed = parseQuery("g.V().outt('x')");
    expect(parsed.errors[0]).toMatchObject({ line: 1, column: 7, offset: 6, text: 'outt' });
    expect(errorOf("g.V().outt('x')")).toMatchObject({ line: 1, column: 7, found: 'outt' });
  });

  it('reports 1-based columns for tokens and tree nodes, and keeps lines and offsets', () => {
    const parsed = parseQuery("g.V()\n  .out('x')");
    const out = parsed.tokens.find(token => token.text === 'out');
    expect(out).toMatchObject({ line: 2, column: 4, start: 9 });

    const terminals: { text: string; line: number; column: number }[] = [];
    const visit = (node: ParsedQuery['tree']): void => {
      if (node.symbol) {
        terminals.push(node.symbol);
      }
      for (let i = 0; i < node.getChildCount(); i++) {
        visit(node.getChild(i)!);
      }
    };
    visit(parsed.tree);
    expect(terminals.find(token => token.text === 'out')).toMatchObject({ line: 2, column: 4 });
  });

  it('exposes class names, rule names and parents', () => {
    const parsed = parseQuery("g.V().out('x')");
    expect(parsed.errors).toEqual([]);
    expect(parsed.tree.className).toBe('QueryListContext');
    expect(parsed.tree.ruleName).toBe('queryList');
    expect(parsed.tree.parent).toBeNull();

    const find = (node: ParsedQuery['tree'], className: string): ParsedQuery['tree'] | null => {
      if (node.className === className) {
        return node;
      }
      for (let i = 0; i < node.getChildCount(); i++) {
        const found = find(node.getChild(i)!, className);
        if (found) {
          return found;
        }
      }
      return null;
    };
    const out = find(parsed.tree, 'TraversalMethod_outContext')!;
    expect(out.ruleName).toBe('traversalMethod_out');
    expect(out.getText()).toBe("out('x')");
    expect(out.start).toMatchObject({ text: 'out', column: 7 });
    expect(out.parent!.className).toBe('TraversalMethodContext');
    expect(out.getChild(0)!.parent).toBe(out);
    expect(out.getChild(0)!.ruleName).toBeUndefined();
    expect(out.getChild(0)!.symbol!.type).toBe(parsed.tokenTypes['K_OUT']);
  });
});

describe('syntax error messages', () => {
  it('flags an unreported error as approximate (rule 0)', () => {
    const parsed = parseQuery("g.V().outt('x')");
    const stub: ParsedQuery = {
      ...parsed,
      errors: [{ ...parsed.errors[0]!, reported: false }],
    };
    expect(report(stub).error.message).toBe(
      'The query does not parse; the position is approximate.'
    );
  });

  it('explains lambdas (rule 1)', () => {
    const error = errorOf('filter(it -> true)');
    expect(error.message).toBe(
      'Lambdas are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).'
    );
    expect(error).toMatchObject({ line: 1, column: 1 });
  });

  it('points to search_gremlin_docs for lambdas when it is registered', () => {
    expect(errorOf('filter(it -> true)', WITH_DOCS_SEARCH).message).toBe(
      'Lambdas are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).' +
        SEARCH_FOR_STEP
    );
  });

  it('leaves the lambda message unchanged when search_gremlin_docs is not registered', () => {
    expect(errorOf('filter(it -> true)', WITHOUT_DOCS_SEARCH).message).toBe(
      'Lambdas are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).'
    );
  });

  it('explains an unclosed string (rule 2)', () => {
    expect(errorOf("g.V().has('name', 'marko'')").message).toBe(
      'A string is not closed, or has a stray quote.'
    );
  });

  it('names an unexpected character (rule 3)', () => {
    expect(errorOf("g.V().out('knows')#").message).toBe("Unexpected character '#'.");
  });

  it('explains closures (rule 4)', () => {
    expect(errorOf('g.V().map{it}').message).toBe(
      'Closures are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).'
    );
  });

  it('points to search_gremlin_docs for closures when it is registered', () => {
    expect(errorOf('g.V().map{it}', WITH_DOCS_SEARCH).message).toBe(
      'Closures are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).' +
        SEARCH_FOR_STEP
    );
  });

  it('leaves the closure message unchanged when search_gremlin_docs is not registered', () => {
    expect(errorOf('g.V().map{it}', WITHOUT_DOCS_SEARCH).message).toBe(
      'Closures are not part of gremlin-lang; use steps instead, for example filter(__.has(...)).'
    );
  });

  it('reports an empty query (rule 5a)', () => {
    expect(errorOf(' ').message).toBe('The query is empty.');
  });

  it('reports a query that ends too early (rule 5)', () => {
    expect(errorOf("g.V().has('a'").message).toBe(
      "The query ends too early; check for a missing ')', ']' or closing quote."
    );
  });

  it('names the member prefix of an unknown member (rule 6b)', () => {
    const order = errorOf("g.V().order().by('age', Order.dsc)");
    expect(order.message).toBe("'dsc' is not a member of Order.");
    expect(order.suggestions).toEqual([]);

    const textP = errorOf("g.V().has('name', TextP.contain('a'))");
    expect(textP.message).toBe("'contain' is not a member of TextP.");
    expect(textP.suggestions).toEqual([]);
  });

  it('suggests step names for an unknown step (rule 6)', () => {
    const outt = errorOf("g.V().outt('x')");
    expect(outt.message).toBe("'outt' is not a Gremlin step.");
    expect(outt.suggestions[0]).toBe('out');
    expect(outt.suggestions.length).toBeLessThanOrEqual(3);

    const v = errorOf('g.v()');
    expect(v.message).toBe("'v' is not a Gremlin step.");
    expect(v.suggestions[0]).toBe('V');

    const addVV = errorOf("g.addVV('x')");
    expect(addVV.message).toBe("'addVV' is not a Gremlin step.");
    expect(addVV.suggestions[0]).toBe('addV');
  });

  it('asks for the traversal source g (rule 7a)', () => {
    for (const query of ['V().count()', "__.out('a')"]) {
      expect(errorOf(query).message).toBe(
        'A query starts with the traversal source g, for example g.V().'
      );
    }
  });

  it('names the step whose arguments hold the error (rule 7)', () => {
    const error = errorOf("g.V().out('x' 'y')");
    expect(error.message).toBe("Unexpected 'y' in the arguments of out().");
    expect(error.message.split("'y'")).toHaveLength(2);
    expect(error.found).toBe("'y'");
  });

  it('names the unexpected token otherwise (rule 8)', () => {
    expect(errorOf('g.V())').message).toBe("Unexpected ')'.");
  });

  it('marks more than one error', () => {
    expect(report(parseQuery('filter(it -> true)')).moreErrors).toBe(true);
    expect(report(parseQuery("g.V().outt('x')")).moreErrors).toBe(false);
  });

  it('describes nothing for a query that parses', () => {
    expect(describeSyntaxError(parseQuery('g.V().count()'))).toBeUndefined();
  });
});

describe('near matches', () => {
  it('ranks case, separators, edit distance and containment, at most three', () => {
    expect(nearMatches('Name', ['other', 'name'])).toEqual(['name']);
    expect(nearMatches('serial_number', ['serial', 'serialNumber'])).toEqual([
      'serialNumber',
      'serial',
    ]);
    expect(nearMatches('agee', ['xyz', 'age'])).toEqual(['age']);
    expect(nearMatches('nmae', ['name'])).toEqual(['name']);
    expect(nearMatches('firstName', ['first'])).toEqual(['first']);
    expect(nearMatches('ab', ['abc'])).toEqual(['abc']);
    expect(nearMatches('id', ['identifier'])).toEqual([]);
    expect(nearMatches('out', ['outA', 'outB', 'outC', 'outD'])).toHaveLength(3);
  });
});
