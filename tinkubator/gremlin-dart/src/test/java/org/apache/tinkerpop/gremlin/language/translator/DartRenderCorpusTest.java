/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.tinkerpop.gremlin.language.translator;

import org.apache.commons.configuration2.ConfigurationConverter;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinAntlrToJava;
import org.apache.tinkerpop.gremlin.language.grammar.GremlinQueryParser;
import org.apache.tinkerpop.gremlin.language.grammar.VariableResolver;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategy;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;

/**
 * Parses the expected Dart gremlin and the Java gremlin of every {@code render-corpus.tsv} row with the parser
 * gremlin-server uses, binding the row's parameters with its default {@code DirectVariableResolver}, and checks that
 * both build the same traversal: the same steps and the same strategies with the same configuration. The resolver
 * puts each value in place of its variable, so a variable is compared by its value, and {@code TextP} takes a
 * variable, which {@code DefaultVariableResolver} hands it as a {@code GValue} it cannot cast to String.
 */
@RunWith(Parameterized.class)
public class DartRenderCorpusTest {

    static final String RESOURCE = "/render-corpus.tsv";

    @Parameterized.Parameter(value = 0)
    public String caseId;

    @Parameterized.Parameter(value = 1)
    public String dartGremlin;

    @Parameterized.Parameter(value = 2)
    public String javaGremlin;

    @Parameterized.Parameter(value = 3)
    public String parameters;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() throws IOException {
        final List<Object[]> data = new ArrayList<>();
        for (final String row : JavaOverloadListTest.readRows(RESOURCE)) {
            final String[] cols = row.split("\t", -1);
            if (cols.length != 5 && cols.length != 6)
                throw new IllegalStateException("render-corpus.tsv row needs 5 or 6 columns: " + row);
            data.add(new Object[]{cols[2], cols[3], cols[4], cols.length == 6 ? cols[5] : ""});
        }
        return data;
    }

    @Test
    public void shouldBuildTheSameTraversalAsJava() {
        final Traversal.Admin<?, ?> dart = parse(dartGremlin);
        final Traversal.Admin<?, ?> java = parse(javaGremlin);
        assertEquals("steps", java.getSteps().toString(), dart.getSteps().toString());
        assertEquals("strategies", strategies(java), strategies(dart));
    }

    private Traversal.Admin<?, ?> parse(final String gremlin) {
        final Map<String, Object> bindings = GremlinQueryParser.parseParameters(parameters);
        final GremlinAntlrToJava visitor = new GremlinAntlrToJava(EmptyGraph.instance(),
                new VariableResolver.DirectVariableResolver(bindings));
        return ((Traversal<?, ?>) GremlinQueryParser.parse(gremlin, visitor)).asAdmin();
    }

    private static List<String> strategies(final Traversal.Admin<?, ?> traversal) {
        final List<String> strategies = new ArrayList<>();
        for (final TraversalStrategy<?> strategy : traversal.getStrategies().toList()) {
            strategies.add(strategy.getClass().getName() +
                    new TreeMap<>(ConfigurationConverter.getMap(strategy.getConfiguration())));
        }
        return strategies;
    }
}
