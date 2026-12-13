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

import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.TextP;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;

import static org.junit.Assert.assertEquals;

/**
 * Compares {@code java-overloads.tsv} with the public overloads of {@code GraphTraversal},
 * {@code GraphTraversalSource} and {@code __} and the public static factories of {@code P} and {@code TextP}, read by
 * reflection from the gremlin-core this module builds against. A new, removed or changed overload fails the build
 * until the list is updated and the overload is mapped in {@code render-corpus.tsv} or {@code exclusions.tsv}.
 */
public class JavaOverloadListTest {

    static final String RESOURCE = "/java-overloads.tsv";

    /**
     * Public methods of the three traversal classes that are not steps: iteration, admin and transaction API. They
     * have no corpus row, as in the overload inventory the corpus was planned from.
     */
    private static final Map<Class<?>, Set<String>> NOT_STEPS = Map.of(
            GraphTraversal.class, Set.of("asAdmin()", "iterate()"),
            GraphTraversalSource.class, Set.of("clone()", "close()", "evaluateInTx(Function<GraphTraversalSource, T>)",
                    "executeInTx(Consumer<GraphTraversalSource>)", "getAnonymousTraversalClass()", "getGraph()",
                    "getGremlinLang()", "getStrategies()", "toString()", "tx()"),
            __.class, Set.of("start()"));

    @Test
    public void shouldListEveryJavaOverload() throws IOException {
        final List<String> actual = reflectedRows();
        final List<String> listed = readRows(RESOURCE);
        if (!actual.equals(listed)) {
            final Path out = Paths.get("target", "java-overloads.actual.tsv");
            Files.createDirectories(out.getParent());
            Files.write(out, actual, StandardCharsets.UTF_8);
            final Set<String> added = new TreeSet<>(actual);
            added.removeAll(listed);
            final Set<String> removed = new TreeSet<>(listed);
            removed.removeAll(actual);
            assertEquals("java-overloads.tsv differs from the Java API (full list written to " + out +
                    "); in Java only: " + added + "; in the file only: " + removed, actual, listed);
        }
    }

    /** One {@code class<TAB>overload} row per overload, sorted. */
    static List<String> reflectedRows() {
        final Set<String> rows = new TreeSet<>();
        for (final Class<?> c : new Class<?>[]{GraphTraversal.class, GraphTraversalSource.class, __.class}) {
            for (final Method m : c.getDeclaredMethods()) {
                if (!isPublicApi(m)) continue;
                final String overload = signature(m);
                if (!NOT_STEPS.get(c).contains(overload)) rows.add(c.getSimpleName() + "\t" + overload);
            }
        }
        for (final Class<?> c : new Class<?>[]{P.class, TextP.class}) {
            for (final Method m : c.getDeclaredMethods()) {
                if (isPublicApi(m) && Modifier.isStatic(m.getModifiers()) && P.class.isAssignableFrom(m.getReturnType()))
                    rows.add(c.getSimpleName() + "\t" + signature(m));
            }
        }
        return new ArrayList<>(rows);
    }

    /** Reads the non-comment, non-blank lines of a test resource. */
    static List<String> readRows(final String resource) throws IOException {
        final List<String> rows = new ArrayList<>();
        try (InputStream in = JavaOverloadListTest.class.getResourceAsStream(resource)) {
            if (in == null) throw new IOException("missing test resource " + resource);
            final BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isEmpty() && !line.startsWith("#")) rows.add(line);
            }
        }
        return rows;
    }

    private static boolean isPublicApi(final Method m) {
        return Modifier.isPublic(m.getModifiers()) && !m.isSynthetic() && !m.isBridge();
    }

    /** The overload as the Java source declares it, for example {@code has(String, P<?>)} or {@code V(Object...)}. */
    static String signature(final Method m) {
        final Type[] params = m.getGenericParameterTypes();
        final StringJoiner joiner = new StringJoiner(", ", m.getName() + "(", ")");
        for (int i = 0; i < params.length; i++) {
            final boolean varargs = m.isVarArgs() && i == params.length - 1;
            joiner.add(varargs ? typeName(componentType(params[i])) + "..." : typeName(params[i]));
        }
        return joiner.toString();
    }

    private static Type componentType(final Type array) {
        return array instanceof GenericArrayType
                ? ((GenericArrayType) array).getGenericComponentType()
                : ((Class<?>) array).getComponentType();
    }

    private static String typeName(final Type t) {
        if (t instanceof Class) {
            final Class<?> c = (Class<?>) t;
            if (c.isArray()) return typeName(c.getComponentType()) + "[]";
            final StringBuilder name = new StringBuilder(c.getSimpleName());
            for (Class<?> e = c.getEnclosingClass(); e != null; e = e.getEnclosingClass())
                name.insert(0, e.getSimpleName() + ".");
            return name.toString();
        }
        if (t instanceof ParameterizedType) {
            final ParameterizedType p = (ParameterizedType) t;
            final StringJoiner joiner = new StringJoiner(", ", typeName(p.getRawType()) + "<", ">");
            for (final Type a : p.getActualTypeArguments()) joiner.add(typeName(a));
            return joiner.toString();
        }
        if (t instanceof WildcardType) {
            final WildcardType w = (WildcardType) t;
            if (w.getLowerBounds().length > 0) return "? super " + typeName(w.getLowerBounds()[0]);
            final Type[] upper = w.getUpperBounds();
            return upper.length == 0 || upper[0] == Object.class ? "?" : "? extends " + typeName(upper[0]);
        }
        if (t instanceof TypeVariable) return ((TypeVariable<?>) t).getName();
        if (t instanceof GenericArrayType) return typeName(((GenericArrayType) t).getGenericComponentType()) + "[]";
        return t.getTypeName();
    }
}
