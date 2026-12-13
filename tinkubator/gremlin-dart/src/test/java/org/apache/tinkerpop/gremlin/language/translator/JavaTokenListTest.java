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

import org.apache.tinkerpop.gremlin.language.antlr.GremlinParser;
import org.apache.tinkerpop.gremlin.process.computer.traversal.step.map.ConnectedComponent;
import org.apache.tinkerpop.gremlin.process.computer.traversal.step.map.PageRank;
import org.apache.tinkerpop.gremlin.process.computer.traversal.step.map.PeerPressure;
import org.apache.tinkerpop.gremlin.process.computer.traversal.step.map.ShortestPath;
import org.apache.tinkerpop.gremlin.process.traversal.DT;
import org.apache.tinkerpop.gremlin.process.traversal.GType;
import org.apache.tinkerpop.gremlin.process.traversal.IO;
import org.apache.tinkerpop.gremlin.process.traversal.Merge;
import org.apache.tinkerpop.gremlin.process.traversal.Operator;
import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.process.traversal.Pick;
import org.apache.tinkerpop.gremlin.process.traversal.Pop;
import org.apache.tinkerpop.gremlin.process.traversal.SackFunctions;
import org.apache.tinkerpop.gremlin.process.traversal.Scope;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategies;
import org.apache.tinkerpop.gremlin.process.traversal.TraversalStrategy;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.WithOptions;
import org.apache.tinkerpop.gremlin.structure.Column;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.junit.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.Assert.assertEquals;

/**
 * Compares {@code java-tokens.txt} and {@code java-strategies.txt} with the tokens, grammar rules and strategies of
 * the gremlin-core and gremlin-language this module builds against, read by reflection. A new, removed or renamed
 * entry fails the build until the list is updated and the entry is mapped in {@code token_parity_test.dart} or
 * excluded in {@code exclusions.tsv}.
 */
public class JavaTokenListTest {

    /** The token enums the grammar uses. */
    private static final Class<?>[] TOKEN_ENUMS = {T.class, Direction.class, Order.class, Scope.class, Pop.class,
            Column.class, VertexProperty.Cardinality.class, Merge.class, Operator.class, DT.class,
            SackFunctions.Barrier.class, Pick.class, GType.class};

    /** The classes whose public static String fields are grammar tokens. */
    private static final Class<?>[] TOKEN_CLASSES = {WithOptions.class, IO.class, ConnectedComponent.class,
            PageRank.class, PeerPressure.class, ShortestPath.class};

    @Test
    public void shouldListEveryJavaToken() throws IOException {
        assertListed("/java-tokens.txt", tokenRows());
    }

    @Test
    public void shouldListEveryRegisteredStrategy() throws Exception {
        assertListed("/java-strategies.txt", strategyRows());
    }

    /**
     * One row per token: {@code class<TAB>name} for each public static constant of a token enum (its enum constants
     * and aliases such as {@code Direction.from}), {@code class<TAB>name<TAB>value} for each public static String
     * field of a token class, and {@code GremlinParser<TAB>rule} for each grammar rule. Sorted.
     */
    static List<String> tokenRows() throws IOException {
        final Set<String> rows = new TreeSet<>();
        for (final Class<?> c : TOKEN_ENUMS) {
            for (final Field f : c.getDeclaredFields()) {
                if (isPublicStatic(f) && f.getType() == c) rows.add(c.getSimpleName() + "\t" + f.getName());
            }
        }
        for (final Class<?> c : TOKEN_CLASSES) {
            for (final Field f : c.getDeclaredFields()) {
                if (isPublicStatic(f) && f.getType() == String.class)
                    rows.add(c.getSimpleName() + "\t" + f.getName() + "\t" + stringValue(f));
            }
        }
        for (final String rule : GremlinParser.ruleNames) rows.add("GremlinParser\t" + rule);
        return new ArrayList<>(rows);
    }

    /**
     * One {@code TraversalStrategies<TAB>name} row per strategy in {@code TraversalStrategies.GlobalCache}'s registry
     * and one {@code name<TAB>value} row per public static String field of that strategy class (its configuration
     * keys). Sorted.
     */
    @SuppressWarnings("unchecked")
    static List<String> strategyRows() throws Exception {
        final Field registry = TraversalStrategies.GlobalCache.class.getDeclaredField("GLOBAL_REGISTRY");
        registry.setAccessible(true);
        final Map<String, Class<? extends TraversalStrategy>> strategies =
                (Map<String, Class<? extends TraversalStrategy>>) registry.get(null);
        final Set<String> rows = new TreeSet<>();
        for (final Map.Entry<String, Class<? extends TraversalStrategy>> e : strategies.entrySet()) {
            rows.add("TraversalStrategies\t" + e.getKey());
            for (final Field f : e.getValue().getDeclaredFields()) {
                if (isPublicStatic(f) && f.getType() == String.class)
                    rows.add(e.getKey() + "\t" + stringValue(f));
            }
        }
        return new ArrayList<>(rows);
    }

    private static void assertListed(final String resource, final List<String> actual) throws IOException {
        final List<String> listed = JavaOverloadListTest.readRows(resource);
        if (!actual.equals(listed)) {
            final Path out = Paths.get("target", resource.substring(1).replace(".txt", ".actual.txt"));
            Files.createDirectories(out.getParent());
            Files.write(out, actual, StandardCharsets.UTF_8);
            final Set<String> added = new TreeSet<>(actual);
            added.removeAll(listed);
            final Set<String> removed = new TreeSet<>(listed);
            removed.removeAll(actual);
            assertEquals(resource.substring(1) + " differs from the Java API (full list written to " + out +
                    "); in Java only: " + added + "; in the file only: " + removed, actual, listed);
        }
    }

    private static boolean isPublicStatic(final Field f) {
        return Modifier.isPublic(f.getModifiers()) && Modifier.isStatic(f.getModifiers()) && !f.isSynthetic();
    }

    private static String stringValue(final Field f) {
        try {
            return (String) f.get(null);
        } catch (IllegalAccessException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
