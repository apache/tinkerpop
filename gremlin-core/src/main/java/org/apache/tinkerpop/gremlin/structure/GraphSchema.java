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
package org.apache.tinkerpop.gremlin.structure;

import java.util.Iterator;
import java.util.Optional;

/**
 * A {@link GraphSchema} groups the schema elements of one {@link Graph} and is returned by {@link Graph#schema()}.
 * It is a view over the graph's schema, not a graph of its own.
 * <p/>
 * The schema is modelled as a graph: every definition is a vertex ({@link VertexType}, {@link EdgeType} or
 * {@link PropertyDefinition}) and definitions are connected by edges with the well-known labels in {@link Tokens}.
 * The {@code from} and {@code to} edges are {@link EdgeRole}s. Every schema vertex has exactly one label, which is
 * the name it defines.
 * <p/>
 * Schema elements are stored apart from the graph's data. They are never returned by {@link Graph#vertices(Object...)},
 * {@link Graph#edges(Object...)}, {@code g.V()} or {@code g.E()}, and are created only through the typed methods of
 * {@link GraphSchema}, {@link VertexType} and {@link EdgeType}. Their {@link Element#graph()} is the graph whose
 * schema they belong to.
 * <p/>
 * Vertex type names are unique within a graph, and so are edge type names. A vertex type and an edge type may share a
 * name. All accessors return the live schema elements, not detached copies.
 */
public interface GraphSchema {

    /**
     * Gets the {@link VertexType}s of this schema. If labels are given, only the vertex types with one of those names
     * are returned, otherwise all vertex types are returned.
     *
     * @param labels the names of the vertex types to return
     * @return the matching vertex types
     */
    public Iterator<VertexType> vertexTypes(final String... labels);

    /**
     * Gets the {@link VertexType} with the given name.
     *
     * @param label the vertex type name
     * @return the vertex type, or an empty {@link Optional} if there is none
     */
    public default Optional<VertexType> vertexType(final String label) {
        final Iterator<VertexType> iter = vertexTypes(label);
        return iter.hasNext() ? Optional.of(iter.next()) : Optional.empty();
    }

    /**
     * Gets the {@link EdgeType}s of this schema. If labels are given, only the edge types with one of those names are
     * returned, otherwise all edge types are returned.
     *
     * @param labels the names of the edge types to return
     * @return the matching edge types
     */
    public Iterator<EdgeType> edgeTypes(final String... labels);

    /**
     * Gets the {@link EdgeType} with the given name.
     *
     * @param label the edge type name
     * @return the edge type, or an empty {@link Optional} if there is none
     */
    public default Optional<EdgeType> edgeType(final String label) {
        final Iterator<EdgeType> iter = edgeTypes(label);
        return iter.hasNext() ? Optional.of(iter.next()) : Optional.empty();
    }

    /**
     * Gets schema elements of any kind ({@link VertexType}, {@link EdgeType}, {@link PropertyDefinition},
     * {@link EdgeRole} and {@link GraphSchema.Tokens#HAS_PROPERTY} edges) by id. If no ids are given, all schema
     * elements are returned. Schema elements are found by id here, not through {@link Graph#vertices(Object...)} or
     * {@link Graph#edges(Object...)}.
     *
     * @param ids the ids of the schema elements to return, or schema elements whose ids are used
     * @return the matching schema elements
     */
    public Iterator<Element> elements(final Object... ids);

    /**
     * Adds a {@link VertexType} with the given name.
     *
     * @param label the name of the vertex type, which is also its label
     * @return the new vertex type
     * @throws IllegalArgumentException      if a vertex type with that name already exists
     * @throws UnsupportedOperationException if this schema is read-only
     */
    public VertexType addVertexType(final String label);

    /**
     * Adds an {@link EdgeType} with the given name.
     *
     * @param label the name of the edge type, which is also its label
     * @return the new edge type
     * @throws IllegalArgumentException      if an edge type with that name already exists
     * @throws UnsupportedOperationException if this schema is read-only
     */
    public EdgeType addEdgeType(final String label);

    /**
     * Well-known edge labels that connect schema elements.
     */
    public static final class Tokens {
        private Tokens() {}

        /**
         * Label of the edge from a {@link VertexType} or {@link EdgeType} to each of its {@link PropertyDefinition}s.
         */
        public static final String HAS_PROPERTY = "hasProperty";

        /**
         * Label of an {@link EdgeRole} from an {@link EdgeType} to a {@link VertexType} that its edges can start from.
         */
        public static final String FROM = "from";

        /**
         * Label of an {@link EdgeRole} from an {@link EdgeType} to a {@link VertexType} that its edges can end at.
         */
        public static final String TO = "to";
    }
}
