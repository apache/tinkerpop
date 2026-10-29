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

import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexType;

import java.util.Iterator;
import java.util.OptionalLong;

/**
 * Reference implementation of {@link VertexType}, a vertex of a TinkerGraph schema whose label is the vertex label it
 * describes. It reports exact instance counts.
 */
public class TinkerVertexType extends TinkerSchemaVertex implements VertexType {

    TinkerVertexType(final Object id, final String label, final TinkerMemoryGraph graph) {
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

    /**
     * Gets the number of data vertices with this type's name, read from the per-label counter that
     * {@link TinkerMemoryGraph} maintains on every write.
     */
    @Override
    public OptionalLong instanceCount() {
        return OptionalLong.of(memoryGraph().vertexLabelCount(name()));
    }

    /**
     * The count is exact.
     */
    @Override
    public boolean isExactCount() {
        return true;
    }
}
