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
package org.apache.tinkerpop.gremlin.tinkergraph.structure;

import org.apache.tinkerpop.gremlin.structure.Direction;
import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexType;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.Iterator;
import java.util.OptionalLong;

/**
 * Reference implementation of {@link EdgeType}, a vertex of a TinkerGraph schema whose label is the edge label it
 * describes. It reports exact instance counts.
 */
public class TinkerEdgeType extends TinkerSchemaVertex implements EdgeType {

    TinkerEdgeType(final Object id, final String label, final TinkerMemoryGraph graph) {
        super(id, label, graph);
    }

    @Override
    public Iterator<PropertyDefinition> propertyDefinitions(final String... propertyKeys) {
        return TinkerGraphSchema.propertyDefinitions(this, propertyKeys);
    }

    @Override
    public PropertyDefinition addPropertyDefinition(final String name) {
        return memoryGraph().schema.addPropertyDefinition(this, name);
    }

    @Override
    public EdgeRole addFrom(final VertexType vertexType, final Object... keyValues) {
        return memoryGraph().schema.addEdgeRole(this, GraphSchema.Tokens.FROM, vertexType, keyValues);
    }

    @Override
    public EdgeRole addTo(final VertexType vertexType, final Object... keyValues) {
        return memoryGraph().schema.addEdgeRole(this, GraphSchema.Tokens.TO, vertexType, keyValues);
    }

    @Override
    public Iterator<EdgeRole> from() {
        return IteratorUtils.map(this.edges(Direction.OUT, GraphSchema.Tokens.FROM), e -> (EdgeRole) e);
    }

    @Override
    public Iterator<EdgeRole> to() {
        return IteratorUtils.map(this.edges(Direction.OUT, GraphSchema.Tokens.TO), e -> (EdgeRole) e);
    }

    /**
     * Gets the number of data edges with this type's name, read from the per-label counter that
     * {@link TinkerMemoryGraph} maintains on every write.
     */
    @Override
    public OptionalLong instanceCount() {
        return OptionalLong.of(memoryGraph().edgeLabelCount(name()));
    }

    /**
     * The count is exact.
     */
    @Override
    public boolean isExactCount() {
        return true;
    }
}
