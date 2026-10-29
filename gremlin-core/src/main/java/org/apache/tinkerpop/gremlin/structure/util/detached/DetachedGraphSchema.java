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
import org.apache.tinkerpop.gremlin.structure.Element;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.VertexType;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A read-only {@link GraphSchema} that is disconnected from a graph, typically the result of deserializing the
 * schema returned by {@code g.schema()}. Its {@code add*} methods reject. {@link #elements(Object...)} finds the
 * vertex types, edge types, property definitions and roles it holds. {@code hasProperty} edges are not part of the
 * serialized form, so they are not among its elements.
 */
public class DetachedGraphSchema implements GraphSchema, Serializable {

    private final List<VertexType> vertexTypes;
    private final List<EdgeType> edgeTypes;
    private final List<EdgeRole> edgeRoles;

    /**
     * Creates the schema and links each {@link DetachedEdgeRole} to the {@link EdgeType} and {@link VertexType} its
     * ids refer to, and each {@link DetachedEdgeType} to its roles.
     *
     * @throws IllegalArgumentException if a role refers to a type that is not among the given types
     */
    public DetachedGraphSchema(final List<? extends VertexType> vertexTypes, final List<? extends EdgeType> edgeTypes,
                               final List<? extends EdgeRole> edgeRoles) {
        this.vertexTypes = Collections.unmodifiableList(new ArrayList<>(vertexTypes));
        this.edgeTypes = Collections.unmodifiableList(new ArrayList<>(edgeTypes));
        this.edgeRoles = Collections.unmodifiableList(new ArrayList<>(edgeRoles));

        final Map<Object, VertexType> vertexTypesById = new HashMap<>();
        this.vertexTypes.forEach(vt -> vertexTypesById.put(vt.id(), vt));
        final Map<Object, EdgeType> edgeTypesById = new HashMap<>();
        this.edgeTypes.forEach(et -> edgeTypesById.put(et.id(), et));

        for (final EdgeRole role : this.edgeRoles) {
            final EdgeType edgeType = edgeTypesById.get(role.edgeType().id());
            final VertexType vertexType = vertexTypesById.get(role.vertexType().id());
            if (null == edgeType || null == vertexType)
                throw new IllegalArgumentException(String.format(
                        "The edge role %s refers to an edge type or vertex type that is not in the schema", role.id()));
            if (role instanceof DetachedEdgeRole)
                ((DetachedEdgeRole) role).internalResolve(edgeType, vertexType);
            if (edgeType instanceof DetachedEdgeType)
                ((DetachedEdgeType) edgeType).internalAddRole(role);
        }
    }

    @Override
    public Iterator<VertexType> vertexTypes(final String... labels) {
        return filter(vertexTypes, labels);
    }

    @Override
    public Iterator<EdgeType> edgeTypes(final String... labels) {
        return filter(edgeTypes, labels);
    }

    @Override
    public Iterator<Element> elements(final Object... ids) {
        final List<Element> all = new ArrayList<>();
        vertexTypes.forEach(vt -> {
            all.add(vt);
            vt.propertyDefinitions().forEachRemaining(all::add);
        });
        edgeTypes.forEach(et -> {
            all.add(et);
            et.propertyDefinitions().forEachRemaining(all::add);
        });
        all.addAll(edgeRoles);
        if (ids.length == 0) return all.iterator();

        final List<Element> found = new ArrayList<>();
        for (final Object id : ids) {
            final Object rawId = id instanceof Element ? ((Element) id).id() : id;
            for (final Element e : all) {
                if (Objects.equals(e.id(), rawId)) found.add(e);
            }
        }
        return found.iterator();
    }

    @Override
    public VertexType addVertexType(final String label) {
        throw DetachedSchemaHelper.readOnly();
    }

    @Override
    public EdgeType addEdgeType(final String label) {
        throw DetachedSchemaHelper.readOnly();
    }

    @Override
    public String toString() {
        return "graphschema[vertexTypes:" + vertexTypes.size() + " edgeTypes:" + edgeTypes.size() + "]";
    }

    private static <T extends Element> Iterator<T> filter(final List<T> types, final String... labels) {
        if (labels.length == 0) return types.iterator();
        final List<T> result = new ArrayList<>();
        for (final T type : types) {
            for (final String label : labels) {
                if (type.labels().contains(label)) {
                    result.add(type);
                    break;
                }
            }
        }
        return result.iterator();
    }
}
