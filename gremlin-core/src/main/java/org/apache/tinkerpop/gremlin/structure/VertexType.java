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

/**
 * A {@link VertexType} is a {@link Vertex} in a {@link GraphSchema} that represents a vertex type definition.
 * The label of this vertex corresponds to the type name it defines (e.g. a {@code VertexType} with label "person"
 * defines the schema for person vertices in the data graph).
 * <p/>
 * Property definitions for this type are connected via {@link GraphSchema.Tokens#HAS_PROPERTY} edges to
 * {@link PropertyDefinition} vertices.
 */
public interface VertexType extends Vertex {

    /**
     * The default label to use for a vertex type.
     */
    public static final String DEFAULT_LABEL = "vertexType";

    /**
     * Get the {@link PropertyDefinition} vertices associated with this vertex type via
     * {@link GraphSchema.Tokens#HAS_PROPERTY} edges.
     *
     * @param propertyKeys the keys of the property definitions to retrieve. If no keys are provided,
     *                     return all property definitions.
     * @return an {@link Iterator} of property definitions for this vertex type
     */
    public Iterator<PropertyDefinition> propertyDefinitions(final String... propertyKeys);

    /**
     * Add a {@link PropertyDefinition} to this vertex type. A new {@link PropertyDefinition} vertex labelled with
     * {@code name} is created in the schema graph and connected to this vertex type by a
     * {@link GraphSchema.Tokens#HAS_PROPERTY} edge. Constraints can then be set as properties of the returned
     * definition.
     *
     * @param name the property key that the definition describes
     * @return the newly created property definition
     */
    public PropertyDefinition addPropertyDefinition(final String name);
}
