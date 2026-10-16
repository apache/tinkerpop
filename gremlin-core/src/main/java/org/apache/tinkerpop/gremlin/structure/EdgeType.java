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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.Optional;

/**
 * An {@link EdgeType} is a {@link Vertex} in a {@link GraphSchema} that represents an edge type definition.
 * The label of this vertex corresponds to the edge type name it defines (e.g. an {@code EdgeType} with label "knows"
 * defines the schema for "knows" edges in the data graph).
 * <p/>
 * Connectivity constraints are expressed via {@link GraphSchema.Tokens#FROM} edges (to the source {@link VertexType})
 * and {@link GraphSchema.Tokens#TO} edges (to the target {@link VertexType}). Each such edge is represented as an
 * {@link EdgeRole} which may carry its own constraints (e.g. multiplicity) as properties on the schema edge.
 * <p/>
 * Property definitions for this type are connected via {@link GraphSchema.Tokens#HAS_PROPERTY} edges to
 * {@link PropertyDefinition} vertices.
 */
public interface EdgeType extends Vertex {

    /**
     * The default label to use for an edge type vertex in the schema graph.
     */
    public static final String DEFAULT_LABEL = "edgeType";

    /**
     * Get the {@link PropertyDefinition} vertices associated with this edge type via
     * {@link GraphSchema.Tokens#HAS_PROPERTY} edges.
     *
     * @param propertyKeys the keys of the property definitions to retrieve. If no keys are provided,
     *                     return all property definitions.
     * @return an {@link Iterator} of property definitions for this edge type
     */
    public Iterator<PropertyDefinition> propertyDefinitions(final String... propertyKeys);

    /**
     * Add a {@link PropertyDefinition} to this edge type. A new {@link PropertyDefinition} vertex labelled with
     * {@code name} is created in the schema graph and connected to this edge type by a
     * {@link GraphSchema.Tokens#HAS_PROPERTY} edge. Constraints can then be set as properties of the returned
     * definition.
     *
     * @param name the property key that the definition describes
     * @return the newly created property definition
     */
    public PropertyDefinition addPropertyDefinition(final String name);

    /**
     * Add a source {@link VertexType} for this edge type. A {@link GraphSchema.Tokens#FROM} edge is created from this
     * edge type to {@code vertexType} and the {@code keyValues} are stored as properties of that edge, so that each
     * role carries its own constraints (e.g. multiplicity).
     *
     * @param vertexType the source vertex type, which must belong to the same schema graph as this edge type
     * @param keyValues  the constraints of the role as key/value pairs
     * @return the {@link EdgeRole} wrapping the new edge
     * @throws IllegalArgumentException if {@code vertexType} belongs to a different schema graph or the
     *                                  {@code keyValues} are not legal key/value pairs
     */
    public EdgeRole addFrom(final VertexType vertexType, final Object... keyValues);

    /**
     * Add a target {@link VertexType} for this edge type. A {@link GraphSchema.Tokens#TO} edge is created from this
     * edge type to {@code vertexType} and the {@code keyValues} are stored as properties of that edge, so that each
     * role carries its own constraints (e.g. multiplicity).
     *
     * @param vertexType the target vertex type, which must belong to the same schema graph as this edge type
     * @param keyValues  the constraints of the role as key/value pairs
     * @return the {@link EdgeRole} wrapping the new edge
     * @throws IllegalArgumentException if {@code vertexType} belongs to a different schema graph or the
     *                                  {@code keyValues} are not legal key/value pairs
     */
    public EdgeRole addTo(final VertexType vertexType, final Object... keyValues);

    /**
     * Get the {@link EdgeRole} objects representing the source vertex type connections for this edge type.
     * These correspond to outgoing {@link GraphSchema.Tokens#FROM} edges from this vertex.
     *
     * @return an {@link Iterator} of edge roles for the source connections
     */
    public Iterator<EdgeRole> from();

    /**
     * Get the {@link EdgeRole} objects representing the target vertex type connections for this edge type.
     * These correspond to outgoing {@link GraphSchema.Tokens#TO} edges from this vertex.
     *
     * @return an {@link Iterator} of edge roles for the target connections
     */
    public Iterator<EdgeRole> to();

    /**
     * Get the source {@link VertexType} vertices connected via {@link GraphSchema.Tokens#FROM} edges.
     *
     * @return a collection of source vertex types
     */
    public default Collection<VertexType> fromVertexTypes() {
        final Collection<VertexType> result = new ArrayList<>();
        from().forEachRemaining(r -> result.add(r.vertexType()));
        return result;
    }

    /**
     * Get the target {@link VertexType} vertices connected via {@link GraphSchema.Tokens#TO} edges.
     *
     * @return a collection of target vertex types
     */
    public default Collection<VertexType> toVertexTypes() {
        final Collection<VertexType> result = new ArrayList<>();
        to().forEachRemaining(r -> result.add(r.vertexType()));
        return result;
    }

    /**
     * Get all {@link EdgeRole} objects for this edge type (both {@code from} and {@code to}).
     *
     * @return a collection of all edge roles
     */
    public default Collection<EdgeRole> edgeRoles() {
        final Collection<EdgeRole> result = new ArrayList<>();
        from().forEachRemaining(result::add);
        to().forEachRemaining(result::add);
        return result;
    }

    /**
     * Look up a specific {@link EdgeRole} by vertex type and direction.
     *
     * @param vertexType the vertex type to match
     * @param direction  {@link Direction#OUT} for a {@code from} role, {@link Direction#IN} for a {@code to} role
     * @return an {@link Optional} containing the matching edge role, or empty if not found
     */
    public default Optional<EdgeRole> edgeRole(final VertexType vertexType, final Direction direction) {
        if (direction == Direction.BOTH)
            throw new IllegalArgumentException("Direction.BOTH is not supported for edgeRole() lookup");
        final Iterator<EdgeRole> roles = direction == Direction.OUT ? from() : to();
        while (roles.hasNext()) {
            final EdgeRole role = roles.next();
            if (role.vertexType().equals(vertexType)) return Optional.of(role);
        }
        return Optional.empty();
    }
}
