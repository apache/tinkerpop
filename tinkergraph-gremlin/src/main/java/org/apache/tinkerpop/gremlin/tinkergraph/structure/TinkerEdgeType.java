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
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.util.iterator.IteratorUtils;

import java.util.Iterator;
import java.util.Set;

/**
 * Reference implementation of {@link EdgeType} backed by a {@link TinkerVertex}. The label of this vertex
 * corresponds to the edge type name it defines in the data graph.
 */
public class TinkerEdgeType extends TinkerVertex implements EdgeType {

    protected TinkerEdgeType(final Object id, final String label, final AbstractTinkerGraph graph) {
        super(id, label, graph);
    }

    protected TinkerEdgeType(final Object id, final Set<String> labels, final AbstractTinkerGraph graph) {
        super(id, labels, graph);
    }

    @Override
    public Iterator<PropertyDefinition> propertyDefinitions(final String... propertyKeys) {
        final Iterator<Vertex> adjacent = this.vertices(Direction.OUT, GraphSchema.Tokens.HAS_PROPERTY);
        if (propertyKeys.length == 0) {
            return IteratorUtils.map(adjacent, v -> (PropertyDefinition) v);
        }
        return IteratorUtils.map(
                IteratorUtils.filter(adjacent, v -> {
                    for (final String key : propertyKeys) {
                        if (v.label().equals(key)) return true;
                    }
                    return false;
                }),
                v -> (PropertyDefinition) v);
    }

    @Override
    public Iterator<EdgeRole> from() {
        return IteratorUtils.map(this.edges(Direction.OUT, GraphSchema.Tokens.FROM), EdgeRole::new);
    }

    @Override
    public Iterator<EdgeRole> to() {
        return IteratorUtils.map(this.edges(Direction.OUT, GraphSchema.Tokens.TO), EdgeRole::new);
    }
}
