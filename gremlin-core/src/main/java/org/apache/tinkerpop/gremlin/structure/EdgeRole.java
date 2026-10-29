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

import java.util.OptionalLong;

/**
 * An {@link EdgeRole} is a {@link GraphSchema.Tokens#FROM} or {@link GraphSchema.Tokens#TO} edge of a
 * {@link GraphSchema}, from an {@link EdgeType} to a {@link VertexType}, in the same way that a {@link VertexType} is
 * a vertex. Its label says which end of the edge type it describes: {@code from} for a vertex type that the edges can
 * start from, {@code to} for one they can end at.
 * <p/>
 * The properties of an {@link EdgeRole} are the constraints of that one connection (for example a
 * {@code multiplicity}), and are read with the usual {@link Edge} methods. Two roles of the same edge type carry
 * independent constraints.
 */
public interface EdgeRole extends Edge {

    /**
     * Gets the {@link EdgeType} this role belongs to, which is its {@link #outVertex()}.
     *
     * @return the edge type
     */
    public EdgeType edgeType();

    /**
     * Gets the {@link VertexType} at this end of the edge type, which is its {@link #inVertex()}.
     *
     * @return the vertex type
     */
    public VertexType vertexType();

    /**
     * Gets the number of data edges of {@link #edgeType()} whose vertex at this end has {@link #vertexType()}, for
     * example the {@code created} edges that start from a {@code person}. An empty result means the count is not
     * tracked, never that it is zero. Implementations must not scan the data to compute it.
     *
     * @return the count, or empty if the provider does not track it
     */
    public default OptionalLong instanceCount() {
        return OptionalLong.empty();
    }

    /**
     * Determines whether {@link #instanceCount()} equals the result of the matching traversal at the time of the
     * call. If {@code false} the count may be an estimate or a periodically recomputed value.
     *
     * @return {@code true} if the count is exact
     */
    public default boolean isExactCount() {
        return false;
    }
}
