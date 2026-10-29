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

import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.structure.VertexType;

import java.util.Iterator;
import java.util.List;
import java.util.OptionalLong;

/**
 * A read-only {@link VertexType} that is disconnected from a graph, typically the result of deserializing a
 * {@link org.apache.tinkerpop.gremlin.structure.GraphSchema}. It holds its constraints, its property definitions and
 * the instance count that was read when it was serialized. {@link #addPropertyDefinition(String)} rejects.
 */
public class DetachedVertexType extends DetachedVertex implements VertexType {

    private final List<PropertyDefinition> propertyDefinitions;
    private final Long instanceCount;
    private final boolean exactCount;

    /**
     * @param id                  the id of the vertex type
     * @param name                the vertex label it describes, which is its label
     * @param properties          its constraints
     * @param propertyDefinitions its property definitions
     * @param instanceCount       its count, or {@code null} if not tracked
     * @param exactCount          whether the count is exact
     */
    public DetachedVertexType(final Object id, final String name, final List<? extends VertexProperty> properties,
                              final List<? extends PropertyDefinition> propertyDefinitions,
                              final Long instanceCount, final boolean exactCount) {
        super(id, name, (List<VertexProperty>) null);
        DetachedSchemaHelper.addProperties(this, properties);
        this.propertyDefinitions = DetachedSchemaHelper.copy(propertyDefinitions);
        this.instanceCount = instanceCount;
        this.exactCount = exactCount;
    }

    @Override
    public Iterator<PropertyDefinition> propertyDefinitions(final String... propertyKeys) {
        return DetachedSchemaHelper.filter(propertyDefinitions, propertyKeys);
    }

    @Override
    public PropertyDefinition addPropertyDefinition(final String name) {
        throw DetachedSchemaHelper.readOnly();
    }

    @Override
    public OptionalLong instanceCount() {
        return null == instanceCount ? OptionalLong.empty() : OptionalLong.of(instanceCount);
    }

    @Override
    public boolean isExactCount() {
        return exactCount;
    }
}
