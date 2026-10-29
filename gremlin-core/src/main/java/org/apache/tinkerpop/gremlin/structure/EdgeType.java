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
import java.util.OptionalLong;

/**
 * An {@link EdgeType} is a vertex of a {@link GraphSchema} that describes an edge label of the graph. Its single label
 * is the name it defines, so the {@link EdgeType} for {@code knows} edges is labelled {@code knows}. Edge type names
 * are unique within a graph, but an edge type may share its name with a {@link VertexType}.
 * <p/>
 * The vertex types its edges connect are given by {@link EdgeRole}s: a {@link GraphSchema.Tokens#FROM} edge to each
 * vertex type its edges can start from and a {@link GraphSchema.Tokens#TO} edge to each vertex type they can end at.
 * Each role carries the constraints of that one connection. Its {@link PropertyDefinition}s are connected to it by
 * {@link GraphSchema.Tokens#HAS_PROPERTY} edges.
 */
public interface EdgeType extends Vertex {

    /**
     * Gets the {@link PropertyDefinition}s of this edge type. If keys are given, only the definitions for those
     * property keys are returned, otherwise all definitions are returned.
     *
     * @param propertyKeys the property keys of the definitions to return
     * @return the matching property definitions
     */
    public Iterator<PropertyDefinition> propertyDefinitions(final String... propertyKeys);

    /**
     * Adds a {@link PropertyDefinition} for the property key {@code name} to this edge type and connects it with a
     * {@link GraphSchema.Tokens#HAS_PROPERTY} edge. The definition belongs to this type only. Constraints are then set
     * as properties of the returned definition.
     *
     * @param name the property key the definition describes, which is also its label
     * @return the new property definition
     * @throws IllegalArgumentException      if this type already has a definition with that name
     * @throws UnsupportedOperationException if the schema is read-only
     */
    public PropertyDefinition addPropertyDefinition(final String name);

    /**
     * Adds a {@link GraphSchema.Tokens#FROM} role from this edge type to {@code vertexType}, saying that edges of this
     * type can start from vertices of that type. The key/value pairs take the same form as in
     * {@link Vertex#addEdge(String, Vertex, Object...)} and are stored as properties of the returned role. A
     * {@link T#id} among them sets the id of the role.
     *
     * @param vertexType the vertex type, which must belong to the same graph as this edge type
     * @param keyValues  the constraints of the role as key/value pairs
     * @return the new role
     * @throws IllegalArgumentException      if {@code vertexType} belongs to another graph or the key/value pairs are
     *                                       not legal
     * @throws UnsupportedOperationException if the schema is read-only
     */
    public EdgeRole addFrom(final VertexType vertexType, final Object... keyValues);

    /**
     * Adds a {@link GraphSchema.Tokens#TO} role from this edge type to {@code vertexType}, saying that edges of this
     * type can end at vertices of that type. The key/value pairs take the same form as in
     * {@link Vertex#addEdge(String, Vertex, Object...)} and are stored as properties of the returned role. A
     * {@link T#id} among them sets the id of the role.
     *
     * @param vertexType the vertex type, which must belong to the same graph as this edge type
     * @param keyValues  the constraints of the role as key/value pairs
     * @return the new role
     * @throws IllegalArgumentException      if {@code vertexType} belongs to another graph or the key/value pairs are
     *                                       not legal
     * @throws UnsupportedOperationException if the schema is read-only
     */
    public EdgeRole addTo(final VertexType vertexType, final Object... keyValues);

    /**
     * Gets the {@link GraphSchema.Tokens#FROM} roles of this edge type.
     *
     * @return the from roles
     */
    public Iterator<EdgeRole> from();

    /**
     * Gets the {@link GraphSchema.Tokens#TO} roles of this edge type.
     *
     * @return the to roles
     */
    public Iterator<EdgeRole> to();

    /**
     * Gets the {@link VertexType}s that edges of this type can start from.
     *
     * @return the vertex types of the from roles
     */
    public default Collection<VertexType> fromVertexTypes() {
        final Collection<VertexType> result = new ArrayList<>();
        from().forEachRemaining(r -> result.add(r.vertexType()));
        return result;
    }

    /**
     * Gets the {@link VertexType}s that edges of this type can end at.
     *
     * @return the vertex types of the to roles
     */
    public default Collection<VertexType> toVertexTypes() {
        final Collection<VertexType> result = new ArrayList<>();
        to().forEachRemaining(r -> result.add(r.vertexType()));
        return result;
    }

    /**
     * Gets all {@link EdgeRole}s of this edge type, the from roles followed by the to roles.
     *
     * @return all roles
     */
    public default Collection<EdgeRole> edgeRoles() {
        final Collection<EdgeRole> result = new ArrayList<>();
        from().forEachRemaining(result::add);
        to().forEachRemaining(result::add);
        return result;
    }

    /**
     * Gets the {@link EdgeRole} of this edge type for a vertex type at one end.
     *
     * @param vertexType the vertex type at that end
     * @param direction  {@link Direction#OUT} for a from role, {@link Direction#IN} for a to role
     * @return the role, or an empty {@link Optional} if there is none
     * @throws IllegalArgumentException if {@code direction} is {@link Direction#BOTH}, because a role always refers to
     *                                  one end of an edge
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

    /**
     * Gets the number of data edges with this type's label. An empty result means the count is not tracked, never
     * that it is zero. Implementations must not scan the data to compute it.
     *
     * @return the count, or empty if the provider does not track it
     */
    public default OptionalLong instanceCount() {
        return OptionalLong.empty();
    }

    /**
     * Determines whether {@link #instanceCount()} equals the result of {@code g.E().hasLabel(name).count()} at the
     * time of the call. If {@code false} the count may be an estimate or a periodically recomputed value.
     *
     * @return {@code true} if the count is exact
     */
    public default boolean isExactCount() {
        return false;
    }
}
