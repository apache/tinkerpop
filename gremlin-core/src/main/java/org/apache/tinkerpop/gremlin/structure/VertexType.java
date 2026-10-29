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
import java.util.OptionalLong;

/**
 * A {@link VertexType} is a vertex of a {@link GraphSchema} that describes a vertex label of the graph. Its single
 * label is the name it defines, so the {@link VertexType} for {@code person} vertices is labelled {@code person}.
 * Vertex type names are unique within a graph.
 * <p/>
 * Its {@link PropertyDefinition}s are connected to it by {@link GraphSchema.Tokens#HAS_PROPERTY} edges. Constraints
 * on the type itself are ordinary properties of this vertex.
 */
public interface VertexType extends Vertex {

    /**
     * Gets the {@link PropertyDefinition}s of this vertex type. If keys are given, only the definitions for those
     * property keys are returned, otherwise all definitions are returned.
     *
     * @param propertyKeys the property keys of the definitions to return
     * @return the matching property definitions
     */
    public Iterator<PropertyDefinition> propertyDefinitions(final String... propertyKeys);

    /**
     * Adds a {@link PropertyDefinition} for the property key {@code name} to this vertex type and connects it with a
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
     * Gets the number of data vertices with this type's label. A vertex with several labels counts toward the type of
     * each of them. An empty result means the count is not tracked, never that it is zero. Implementations must not
     * scan the data to compute it.
     *
     * @return the count, or empty if the provider does not track it
     */
    public default OptionalLong instanceCount() {
        return OptionalLong.empty();
    }

    /**
     * Determines whether {@link #instanceCount()} equals the result of {@code g.V().hasLabel(name).count()} at the
     * time of the call. If {@code false} the count may be an estimate or a periodically recomputed value.
     *
     * @return {@code true} if the count is exact
     */
    public default boolean isExactCount() {
        return false;
    }
}
