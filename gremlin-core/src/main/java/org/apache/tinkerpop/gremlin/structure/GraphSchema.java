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
 * A {@link GraphSchema} is a {@link Graph} that describes the types, property definitions, and constraints governing
 * the structure of a data graph. Because it extends {@code Graph}, the schema is itself traversable with Gremlin.
 * <p/>
 * Type definitions ({@link VertexType}, {@link EdgeType}, {@link PropertyDefinition}) are vertices in the schema
 * graph, connected by well-known edge labels defined in {@link Tokens}.
 */
public interface GraphSchema extends Graph {

    /**
     * Get the {@link VertexType} definitions in this schema graph. If labels are provided, only return vertex types
     * matching those labels. If no labels are provided, return all vertex types.
     *
     * @param labels the labels of the vertex types to retrieve
     * @return an {@link Iterator} of vertex types matching the provided labels
     */
    public Iterator<VertexType> vertexTypes(final String... labels);

    /**
     * Get a single {@link VertexType} by label.
     *
     * @param label the vertex type label
     * @return an {@link Optional} containing the vertex type, or empty if not found
     */
    public default Optional<VertexType> vertexType(final String label) {
        final Iterator<VertexType> iter = vertexTypes(label);
        return iter.hasNext() ? Optional.of(iter.next()) : Optional.empty();
    }

    /**
     * Get the {@link EdgeType} definitions in this schema graph. If labels are provided, only return edge types
     * matching those labels. If no labels are provided, return all edge types.
     *
     * @param labels the labels of the edge types to retrieve
     * @return an {@link Iterator} of edge types matching the provided labels
     */
    public Iterator<EdgeType> edgeTypes(final String... labels);

    /**
     * Get a single {@link EdgeType} by label.
     *
     * @param label the edge type label
     * @return an {@link Optional} containing the edge type, or empty if not found
     */
    public default Optional<EdgeType> edgeType(final String label) {
        final Iterator<EdgeType> iter = edgeTypes(label);
        return iter.hasNext() ? Optional.of(iter.next()) : Optional.empty();
    }

    /**
     * Add a {@link VertexType} to this schema graph with the given label.
     *
     * @param label the type name for the vertex type
     * @return the newly created vertex type
     */
    public VertexType addVertexType(final String label);

    /**
     * Add an {@link EdgeType} to this schema graph with the given label.
     *
     * @param label the type name for the edge type
     * @return the newly created edge type
     */
    public EdgeType addEdgeType(final String label);

    /**
     * Add a {@link PropertyDefinition} to this schema graph with the given name.
     *
     * @param name the property name
     * @return the newly created property definition
     */
    public PropertyDefinition addPropertyDefinition(final String name);

    /**
     * Well-known edge labels and property keys used to connect and describe schema elements.
     */
    public static final class Tokens {
        private Tokens() {}

        /**
         * Edge label connecting a type vertex to its {@link PropertyDefinition} vertices.
         */
        public static final String HAS_PROPERTY = "hasProperty";

        /**
         * Edge label connecting an {@link EdgeType} vertex to its source {@link VertexType} vertex.
         */
        public static final String FROM = "from";

        /**
         * Edge label connecting an {@link EdgeType} vertex to its target {@link VertexType} vertex.
         */
        public static final String TO = "to";
    }
}
