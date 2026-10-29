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

import org.apache.tinkerpop.gremlin.structure.EdgeRole;
import org.apache.tinkerpop.gremlin.structure.EdgeType;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.PropertyDefinition;
import org.apache.tinkerpop.gremlin.structure.VertexProperty;
import org.apache.tinkerpop.gremlin.structure.VertexType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.OptionalLong;

/**
 * A read-only {@link EdgeType} that is disconnected from a graph, typically the result of deserializing a
 * {@link GraphSchema}. It holds its constraints, its property definitions, its roles and the instance count that was
 * read when it was serialized. Its {@code add*} methods reject.
 */
public class DetachedEdgeType extends DetachedVertex implements EdgeType {

    private final List<PropertyDefinition> propertyDefinitions;
    private final Long instanceCount;
    private final boolean exactCount;
    private final List<EdgeRole> from = new ArrayList<>();
    private final List<EdgeRole> to = new ArrayList<>();

    /**
     * @param id                  the id of the edge type
     * @param name                the edge label it describes, which is its label
     * @param properties          its constraints
     * @param propertyDefinitions its property definitions
     * @param instanceCount       its count, or {@code null} if not tracked
     * @param exactCount          whether the count is exact
     */
    public DetachedEdgeType(final Object id, final String name, final List<? extends VertexProperty> properties,
                            final List<? extends PropertyDefinition> propertyDefinitions,
                            final Long instanceCount, final boolean exactCount) {
        super(id, name, (List<VertexProperty>) null);
        DetachedSchemaHelper.addProperties(this, properties);
        this.propertyDefinitions = DetachedSchemaHelper.copy(propertyDefinitions);
        this.instanceCount = instanceCount;
        this.exactCount = exactCount;
    }

    /**
     * Creates a stand-in that carries only the id, for a role read without its schema.
     */
    DetachedEdgeType(final Object id) {
        this(id, null, null, null, null, false);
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
    public EdgeRole addFrom(final VertexType vertexType, final Object... keyValues) {
        throw DetachedSchemaHelper.readOnly();
    }

    @Override
    public EdgeRole addTo(final VertexType vertexType, final Object... keyValues) {
        throw DetachedSchemaHelper.readOnly();
    }

    @Override
    public Iterator<EdgeRole> from() {
        return Collections.unmodifiableList(from).iterator();
    }

    @Override
    public Iterator<EdgeRole> to() {
        return Collections.unmodifiableList(to).iterator();
    }

    @Override
    public OptionalLong instanceCount() {
        return null == instanceCount ? OptionalLong.empty() : OptionalLong.of(instanceCount);
    }

    @Override
    public boolean isExactCount() {
        return exactCount;
    }

    void internalAddRole(final EdgeRole role) {
        if (role.labels().contains(GraphSchema.Tokens.FROM))
            from.add(role);
        else
            to.add(role);
    }
}
