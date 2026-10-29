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
package org.apache.tinkerpop.gremlin.structure.util.detached;

import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.Property;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.List;
import java.util.OptionalLong;

/**
 * A read-only {@link EdgeRole} that is disconnected from a graph, typically the result of deserializing a
 * {@link org.apache.tinkerpop.gremlin.structure.GraphSchema}. A serialized role refers to its edge type and vertex
 * type by id. When it is read as part of a {@link DetachedGraphSchema} those ids are resolved to the schema's own
 * {@link DetachedEdgeType} and {@link DetachedVertexType}. A role read on its own refers to stand-ins that carry only
 * the ids.
 */
public class DetachedEdgeRole extends DetachedEdge implements EdgeRole {

    private EdgeType edgeType;
    private VertexType vertexType;
    private final Long instanceCount;
    private final boolean exactCount;

    /**
     * @param id            the id of the role
     * @param label         {@code from} or {@code to}
     * @param edgeTypeId    the id of its edge type
     * @param vertexTypeId  the id of its vertex type
     * @param properties    its constraints
     * @param instanceCount its count, or {@code null} if not tracked
     * @param exactCount    whether the count is exact
     */
    public DetachedEdgeRole(final Object id, final String label, final Object edgeTypeId, final Object vertexTypeId,
                            final List<? extends Property> properties, final Long instanceCount,
                            final boolean exactCount) {
        super(id, label, (List<Property>) null, edgeTypeId, null, vertexTypeId, null);
        DetachedSchemaHelper.addProperties(this, properties);
        this.edgeType = new DetachedEdgeType(edgeTypeId);
        this.vertexType = new DetachedVertexType(vertexTypeId, null, null, null, null, false);
        this.instanceCount = instanceCount;
        this.exactCount = exactCount;
    }

    @Override
    public EdgeType edgeType() {
        return edgeType;
    }

    @Override
    public VertexType vertexType() {
        return vertexType;
    }

    @Override
    public Vertex outVertex() {
        return edgeType;
    }

    @Override
    public Vertex inVertex() {
        return vertexType;
    }

    @Override
    public java.util.Iterator<Vertex> vertices(final Direction direction) {
        switch (direction) {
            case OUT:
                return IteratorUtils.of(edgeType);
            case IN:
                return IteratorUtils.of(vertexType);
            default:
                return IteratorUtils.of(edgeType, vertexType);
        }
    }

    @Override
    public OptionalLong instanceCount() {
        return null == instanceCount ? OptionalLong.empty() : OptionalLong.of(instanceCount);
    }

    @Override
    public boolean isExactCount() {
        return exactCount;
    }

    void internalResolve(final EdgeType edgeType, final VertexType vertexType) {
        this.edgeType = edgeType;
        this.vertexType = vertexType;
    }
}
