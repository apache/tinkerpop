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
package org.apache.tinkerpop.gremlin.fluency;

import org.apache.tinkerpop.gremlin.structure.Edge;
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.AbstractTinkerGraph;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerMemoryGraph;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;

/**
 * Adds seeded random elements to a graph so that a traversal which only matches its reference because of the data
 * stops matching. Additions are drawn from the graph's own data: vertices take an existing vertex's labels and edges
 * an existing edge's label and endpoint types. An added element always gets each key that every element of its
 * label carries, and each key that only some of them carry by chance, so a traversal may not assume an optional key
 * is there but need not defend against a required one being missing. Every value is one already used for that key
 * somewhere in the graph, so a country vertex may get an airport's code. No added edge
 * connects a vertex to itself. Every preloaded graph and every domain graph has a {@link DomainSchema}, and the
 * additions keep to what it understands about each relation: an added edge never gives a vertex a second parent in a
 * hierarchy, a second container or a second edge of a type marked one, and never closes a cycle through hierarchy or
 * acyclic edges, so a traversal written against the schema need not defend against data the schema rules out. Nothing is removed or changed, so ids and the parameters that refer to them still resolve. The
 * same seed on the same graph always adds the same elements with the same ids.
 */
final class Perturber {
    /**
     * The share of a graph's vertex and edge counts that is added.
     */
    static final double SHARE = 0.10;
    static final int MIN_VERTICES = 3;
    static final int MIN_EDGES = 6;

    /**
     * The chance that an added element gets a key that only some elements of its label carry.
     */
    private static final double KEY_CHANCE = 0.7;

    /**
     * How many endpoint pairs are drawn for an added edge before it is left out because none is allowed.
     */
    private static final int ENDPOINT_ATTEMPTS = 20;

    private static final Comparator<Element> BY_ID = Comparator.comparing(e -> String.valueOf(e.id()));

    private Perturber() {}

    /**
     * Copies a TinkerGraph with the same configuration, ids, labels, properties and meta-properties.
     */
    static AbstractTinkerGraph copy(final AbstractTinkerGraph source) {
        final AbstractTinkerGraph copy = FluencyWorld.registerTestServices(TinkerMemoryGraph.open(source.configuration()));
        final Map<Object, Vertex> vertices = new HashMap<>();
        for (Vertex v : sorted(source.vertices())) {
            final Vertex c = addVertex(copy, v.labels(), T.id, v.id());
            v.properties().forEachRemaining(vp -> {
                final List<Object> keyValues = new ArrayList<>();
                keyValues.add(T.id);
                keyValues.add(vp.id());
                vp.properties().forEachRemaining(p -> {
                    keyValues.add(p.key());
                    keyValues.add(p.value());
                });
                c.property(VertexProperty.Cardinality.list, vp.key(), vp.value(), keyValues.toArray());
            });
            vertices.put(v.id(), c);
        }
        for (Edge e : sorted(source.edges())) {
            final List<Object> keyValues = new ArrayList<>();
            keyValues.add(T.id);
            keyValues.add(e.id());
            e.properties().forEachRemaining(p -> {
                keyValues.add(p.key());
                keyValues.add(p.value());
            });
            vertices.get(e.outVertex().id()).addEdge(e.label(), vertices.get(e.inVertex().id()), keyValues.toArray());
        }
        return copy;
    }

    /**
     * Adds about {@link #SHARE} of the graph's vertex and edge counts, at least {@link #MIN_VERTICES} vertices and
     * {@link #MIN_EDGES} edges. An empty graph is left alone, as it has no schema to draw from.
     *
     * @param graphName the name of the scenario's graph, which picks its schema, with {@code empty} for a domain
     *                  graph built on the empty graph
     * @throws IllegalStateException if the additions break the graph's schema, which is a fault in the perturber
     *                               rather than in the scenario
     */
    static void perturb(final Graph graph, final String graphName, final long seed) {
        final List<Vertex> vertices = sorted(graph.vertices());
        final List<Edge> edges = sorted(graph.edges());
        if (vertices.isEmpty()) return;

        final DomainSchema schema = DomainSchema.forGraph(graphName, graph);
        final Function<Vertex, String> typeOf = null == schema ?
                v -> new TreeSet<>(v.labels()).first() : schema::vertexType;
        final List<String> before = null == schema ? null : schema.violations(graph);

        final Random random = new Random(seed);
        final Map<String, Map<String, Integer>> vertexKeys = new TreeMap<>();
        final Map<String, List<Object>> vertexValues = new HashMap<>();
        final Map<String, Integer> vertexCounts = new HashMap<>();
        final Map<String, List<Vertex>> byLabel = new TreeMap<>();
        for (Vertex v : vertices) {
            final String type = typeOf.apply(v);
            vertexCounts.merge(type, 1, Integer::sum);
            byLabel.computeIfAbsent(type, k -> new ArrayList<>()).add(v);
            final Map<String, Integer> keys = vertexKeys.computeIfAbsent(type, k -> new TreeMap<>());
            v.properties().forEachRemaining(vp ->
                    vertexValues.computeIfAbsent(vp.key(), k -> new ArrayList<>()).add(vp.value()));
            // a multi-property counts once for its vertex
            v.keys().forEach(key -> keys.merge(key, 1, Integer::sum));
        }

        final int vertexCount = Math.max(MIN_VERTICES, (int) Math.round(vertices.size() * SHARE));
        for (int i = 0; i < vertexCount; i++) {
            final Vertex template = vertices.get(random.nextInt(vertices.size()));
            final String type = typeOf.apply(template);
            final List<Object> keyValues = new ArrayList<>();
            addValues(random, vertexKeys.get(type), vertexCounts.get(type), vertexValues, keyValues);
            byLabel.get(type).add(addVertex(graph, template.labels(), keyValues.toArray()));
        }

        if (!edges.isEmpty()) addEdges(edges, byLabel, typeOf, schema, random);

        if (null != schema) {
            final List<String> added = new ArrayList<>(schema.violations(graph));
            added.removeAll(before);
            if (!added.isEmpty())
                throw new IllegalStateException(String.format("Perturbing with seed %d broke the %s schema: %s",
                        seed, schema.getName(), added));
        }
    }

    private static void addEdges(final List<Edge> edges, final Map<String, List<Vertex>> byLabel,
                                 final Function<Vertex, String> typeOf, final DomainSchema schema,
                                 final Random random) {
        final Map<String, Map<String, Integer>> edgeKeys = new TreeMap<>();
        final Map<String, Integer> edgeCounts = new HashMap<>();
        final Map<String, List<Object>> edgeValues = new HashMap<>();
        for (Edge e : edges) {
            edgeCounts.merge(e.label(), 1, Integer::sum);
            final Map<String, Integer> keys = edgeKeys.computeIfAbsent(e.label(), k -> new TreeMap<>());
            e.properties().forEachRemaining(p -> {
                keys.merge(p.key(), 1, Integer::sum);
                edgeValues.computeIfAbsent(p.key(), k -> new ArrayList<>()).add(p.value());
            });
        }

        final int edgeCount = Math.max(MIN_EDGES, (int) Math.round(edges.size() * SHARE));
        for (int i = 0; i < edgeCount; i++) {
            final Edge template = edges.get(random.nextInt(edges.size()));
            final List<Vertex> outs = byLabel.get(typeOf.apply(template.outVertex()));
            final List<Vertex> ins = byLabel.get(typeOf.apply(template.inVertex()));
            final DomainSchema.EdgeType type = null == schema ? null : schema.edgeType(template);
            for (int attempt = 0; attempt < ENDPOINT_ATTEMPTS; attempt++) {
                final Vertex out = outs.get(random.nextInt(outs.size()));
                final Vertex in = ins.get(random.nextInt(ins.size()));
                // an added edge never joins a vertex to itself, even where the schema allows it
                if (out.id().equals(in.id()) || (null != type && !schema.allows(type, out, in))) continue;

                final List<Object> keyValues = new ArrayList<>();
                addValues(random, edgeKeys.get(template.label()), edgeCounts.get(template.label()), edgeValues,
                        keyValues);
                out.addEdge(template.label(), in, keyValues.toArray());
                break;
            }
        }
    }

    /**
     * Adds a vertex with every one of the labels, in order, as a graph that allows several labels a vertex keeps
     * them all.
     */
    private static Vertex addVertex(final Graph graph, final Set<String> labels, final Object... keyValues) {
        final List<String> sorted = new ArrayList<>(new TreeSet<>(labels));
        final List<Object> all = new ArrayList<>(Arrays.asList(keyValues));
        if (!sorted.isEmpty()) {
            all.add(T.label);
            all.add(sorted.get(0));
        }
        final Vertex v = graph.addVertex(all.toArray());
        for (String label : sorted.subList(Math.min(1, sorted.size()), sorted.size())) v.addLabel(label);
        return v;
    }

    /**
     * Adds a value for each key of a label: always for a key all of the label's elements carry, and with
     * {@link #KEY_CHANCE} for the others.
     *
     * @param keys      the keys of the label, with how many of its elements carry each one
     * @param elements  how many elements have the label
     */
    private static void addValues(final Random random, final Map<String, Integer> keys, final int elements,
                                  final Map<String, List<Object>> values, final List<Object> keyValues) {
        for (Map.Entry<String, Integer> entry : keys.entrySet()) {
            final String key = entry.getKey();
            if (entry.getValue() < elements && random.nextDouble() >= KEY_CHANCE) continue;
            final List<Object> pool = values.get(key);
            keyValues.add(key);
            keyValues.add(pool.get(random.nextInt(pool.size())));
        }
    }

    private static <E extends Element> List<E> sorted(final Iterator<E> elements) {
        final List<E> list = IteratorUtils.list(elements);
        list.sort(BY_ID);
        return list;
    }
}
