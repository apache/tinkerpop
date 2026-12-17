/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import {
    ATNSimulator,
    BaseErrorListener,
    CharStream,
    CommonTokenStream,
    ErrorNode,
    LexerNoViableAltException,
    ParseTree,
    PredictionMode,
    Recognizer,
    RecognitionException,
    Token,
} from 'antlr4ng';
import { GremlinLexer } from '../grammar/GremlinLexer.js';
import { GremlinParser } from '../grammar/GremlinParser.js';

/**
 * A syntax error found while parsing a Gremlin string.
 */
export interface GremlinSyntaxError {
    /** Whether the lexer or the parser reported the error. */
    readonly source: 'lexer' | 'parser';
    /** 1-based line, as ANTLR reports it. */
    readonly line: number;
    /** 0-based column, as ANTLR reports it. */
    readonly column: number;
    /** 0-based character index of the offending text. */
    readonly offset: number;
    /** The offending text, `<EOF>` at the end of the input. */
    readonly text: string;
    /** ANTLR's message unchanged, or a fixed text when no listener reported the error. */
    readonly message: string;
    /** Display names of the expected tokens when known, else empty. */
    readonly expected: readonly string[];
    /** False only when no listener reported the error and its position is a best guess. */
    readonly reported: boolean;
}

/**
 * A token of the token stream a parse was made from.
 */
export interface GremlinToken {
    /** Token type, compared through {@link GremlinParseResult.tokenTypes}. */
    readonly type: number;
    /** The token's text, `<EOF>` for the end of the input. */
    readonly text: string;
    /** 0-based character index. */
    readonly start: number;
    /** 1-based line. */
    readonly line: number;
    /** 0-based column. */
    readonly column: number;
    /** Index in the token stream. */
    readonly tokenIndex: number;
}

/**
 * The result of {@link parseGremlin}.
 */
export interface GremlinParseResult {
    /**
     * The parse tree, a `QueryListContext`, present even when `errors` is not empty. Its shape follows the rule and
     * alternative names of Gremlin.g4, with no compatibility promise beyond that grammar.
     */
    readonly tree: ParseTree;
    /**
     * The syntax errors sorted by offset. Empty only when no listener reported an error, the parser counted none and
     * the tree has no error node.
     */
    readonly errors: readonly GremlinSyntaxError[];
    /** Each symbolic name of the GremlinLexer vocabulary mapped to its token type, plus `EOF: -1`. */
    readonly tokenTypes: Readonly<Record<string, number>>;
    /** The default-channel tokens the returned parse was made from, EOF included. */
    readonly tokens: readonly GremlinToken[];
    /** GremlinParser's rule names, indexed by a context's `ruleIndex`. */
    readonly ruleNames: readonly string[];
}

const BACKSTOP_MESSAGE = 'syntax error reported without a listener call';

/**
 * Error listener that records every syntax error it is told about.
 */
class CollectingErrorListener extends BaseErrorListener {
    readonly errors: GremlinSyntaxError[] = [];

    constructor(private readonly source: 'lexer' | 'parser') {
        super();
    }

    override syntaxError<S extends Token, T extends ATNSimulator>(
        recognizer: Recognizer<T>,
        offendingSymbol: S | null,
        line: number,
        column: number,
        msg: string,
        e: RecognitionException | null,
    ): void {
        if (this.source === 'lexer') {
            const lexer = recognizer as unknown as GremlinLexer;
            const startIndex = (e as LexerNoViableAltException).startIndex;
            this.errors.push({
                source: 'lexer',
                line,
                column,
                offset: startIndex,
                text: lexer.inputStream.getTextFromRange(startIndex, lexer.inputStream.index),
                message: msg,
                expected: [],
                reported: true,
            });
            return;
        }

        const parser = recognizer as unknown as GremlinParser;
        const expectedTokens = e != null ? e.getExpectedTokens() : parser.getExpectedTokens();
        const expected = (expectedTokens?.toArray() ?? [])
            .map((type) => parser.vocabulary.getDisplayName(type))
            .filter((name): name is string => name != null);
        this.errors.push({
            source: 'parser',
            line,
            column,
            offset: offendingSymbol?.start ?? 0,
            text: offendingSymbol != null ? tokenText(offendingSymbol) : '',
            message: msg,
            expected,
            reported: true,
        });
    }
}

function tokenText(token: Token): string {
    return token.text ?? (token.type === Token.EOF ? '<EOF>' : '');
}

function collectErrorNodes(tree: ParseTree, found: ErrorNode[]): ErrorNode[] {
    if (tree instanceof ErrorNode) {
        found.push(tree);
    }
    for (let i = 0; i < tree.getChildCount(); i++) {
        const child = tree.getChild(i);
        if (child != null) {
            collectErrorNodes(child, found);
        }
    }
    return found;
}

/**
 * Decides which syntax errors a parse attempt has: the listener errors sorted by offset (lexer first at equal
 * offsets, then in collection order), or, when no listener was called but the parser counted an error or the tree
 * has an error node, exactly one error whose position is a best guess.
 */
export function collectSyntaxErrors(
    lexerErrors: readonly GremlinSyntaxError[],
    parserErrors: readonly GremlinSyntaxError[],
    syntaxErrorCount: number,
    tree: ParseTree,
    query: string,
): GremlinSyntaxError[] {
    const reported = [...lexerErrors, ...parserErrors];
    if (reported.length > 0) {
        return reported.sort(
            (a, b) => a.offset - b.offset || (a.source === b.source ? 0 : a.source === 'lexer' ? -1 : 1),
        );
    }

    const errorNodes = collectErrorNodes(tree, []);
    if (syntaxErrorCount <= 0 && errorNodes.length === 0) {
        return [];
    }

    const backstop = (line: number, column: number, offset: number, text: string): GremlinSyntaxError[] => [
        { source: 'parser', line, column, offset, text, message: BACKSTOP_MESSAGE, expected: [], reported: false },
    ];

    const real = errorNodes
        .filter((node) => node.symbol.tokenIndex !== -1)
        .sort((a, b) => a.symbol.tokenIndex - b.symbol.tokenIndex);
    if (real.length > 0) {
        const symbol = real[0].symbol;
        return backstop(symbol.line, symbol.column, symbol.start, tokenText(symbol));
    }

    if (errorNodes.length > 0) {
        const symbol = errorNodes[0].symbol;
        let lineStart = 0;
        for (let line = 1; line < symbol.line; line++) {
            const newline = query.indexOf('\n', lineStart);
            if (newline === -1) {
                lineStart = query.length;
                break;
            }
            lineStart = newline + 1;
        }
        const offset = Math.min(lineStart + symbol.column, query.length);
        return backstop(symbol.line, symbol.column, offset, tokenText(symbol));
    }

    return backstop(1, 0, 0, '');
}

interface ParseAttempt {
    tree: ParseTree;
    errors: GremlinSyntaxError[];
    tokens: GremlinToken[];
}

function attempt(query: string, predictionMode: number): ParseAttempt {
    const lexer = new GremlinLexer(CharStream.fromString(query));
    const lexerListener = new CollectingErrorListener('lexer');
    lexer.removeErrorListeners();
    lexer.addErrorListener(lexerListener);

    const tokenStream = new CommonTokenStream(lexer);
    const parser = new GremlinParser(tokenStream);
    const parserListener = new CollectingErrorListener('parser');
    parser.removeErrorListeners();
    parser.addErrorListener(parserListener);
    parser.interpreter.predictionMode = predictionMode;

    const tree = parser.queryList();
    const errors = collectSyntaxErrors(
        lexerListener.errors,
        parserListener.errors,
        parser.numberOfSyntaxErrors,
        tree,
        query,
    );

    tokenStream.fill();
    const tokens = tokenStream
        .getTokens()
        .filter((token) => token.channel === Token.DEFAULT_CHANNEL)
        .map((token) => ({
            type: token.type,
            text: tokenText(token),
            start: token.start,
            line: token.line,
            column: token.column,
            tokenIndex: token.tokenIndex,
        }));

    return { tree, errors, tokens };
}

function buildTokenTypes(): Readonly<Record<string, number>> {
    const types: Record<string, number> = {};
    GremlinLexer.symbolicNames.forEach((name, type) => {
        if (name != null) {
            types[name] = type;
        }
    });
    types.EOF = Token.EOF;
    return Object.freeze(types);
}

const tokenTypes = buildTokenTypes();
const ruleNames: readonly string[] = Object.freeze([...GremlinParser.ruleNames]);

/**
 * Parses a Gremlin string with the Gremlin.g4 grammar and returns its parse tree together with every syntax error
 * and its position. The parse tries SLL prediction first and, if that attempt has any error, parses again with LL
 * prediction from fresh objects, so positions are those of the input. The tree's shape follows the rule and
 * alternative names of Gremlin.g4, with no compatibility promise beyond that grammar.
 *
 * @param query The Gremlin string to parse.
 * @returns The tree, the errors sorted by offset, the default-channel tokens, the token types and the rule names.
 */
export function parseGremlin(query: string): GremlinParseResult {
    let result = attempt(query, PredictionMode.SLL);
    if (result.errors.length > 0) {
        result = attempt(query, PredictionMode.LL);
    }
    return { tree: result.tree, errors: result.errors, tokens: result.tokens, tokenTypes, ruleNames };
}
