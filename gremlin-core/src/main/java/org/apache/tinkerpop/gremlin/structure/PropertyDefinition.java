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

/**
 * A {@link PropertyDefinition} is a {@link Vertex} in a {@link GraphSchema} that represents a property definition.
 * It is connected to its parent type vertex (e.g. {@link VertexType}) via a {@link GraphSchema.Tokens#HAS_PROPERTY}
 * edge.
 * <p/>
 * Constraints such as data type, required, and cardinality are stored as regular properties on this vertex and are
 * accessed via the standard {@link Vertex#property(String)} and {@link Vertex#properties(String...)} methods.
 */
public interface PropertyDefinition extends Vertex {

    /**
     * The default label to use for a property definition.
     */
    public static final String DEFAULT_LABEL = "propertyDefinition";
}
