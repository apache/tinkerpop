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

import java.util.Objects;

/**
 * An {@link EdgeRole} represents the connection between an {@link EdgeType} and a {@link VertexType} in a
 * {@link GraphSchema}. It wraps a {@code from} or {@code to} edge in the schema graph, providing access to the
 * connected {@link VertexType} and any constraint properties (e.g. multiplicity) stored on that edge.
 * <p/>
 * An {@code EdgeRole} is an in-memory object, not a vertex in the schema graph. It is a view over the underlying
 * schema edge.
 */
public class EdgeRole {

    private final Edge edge;

    /**
     * Create an {@link EdgeRole} wrapping the given schema edge.
     *
     * @param edge the {@code from} or {@code to} edge in the schema graph
     */
    public EdgeRole(final Edge edge) {
        this.edge = edge;
    }

    /**
     * Get the {@link VertexType} that this role connects to.
     *
     * @return the target vertex type
     */
    public VertexType vertexType() {
        return (VertexType) edge.inVertex();
    }

    /**
     * Get the underlying schema edge, which may carry constraint properties such as multiplicity.
     *
     * @return the schema edge
     */
    public Edge edge() {
        return edge;
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) return true;
        if (!(o instanceof EdgeRole)) return false;
        return Objects.equals(this.edge, ((EdgeRole) o).edge);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(this.edge);
    }

    @Override
    public String toString() {
        return "EdgeRole{" + edge.label() + " -> " + vertexType().label() + "}";
    }
}
