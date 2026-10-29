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

import java.util.OptionalLong;

/**
 * A {@link PropertyDefinition} is a vertex of a {@link GraphSchema} that describes a property of one
 * {@link VertexType} or {@link EdgeType}. Its single label is the property key it describes. It belongs to exactly one
 * type, which connects to it by a {@link GraphSchema.Tokens#HAS_PROPERTY} edge, so two types with a property of the
 * same name have two separate definitions.
 * <p/>
 * Constraints such as {@code type} (a {@link org.apache.tinkerpop.gremlin.process.traversal.GType}), {@code required}
 * or {@code unique} are ordinary single-valued properties of the definition.
 */
public interface PropertyDefinition extends Vertex {

    /**
     * Gets the number of data elements of the owning type that have this property key. An empty result means the
     * count is not tracked, never that it is zero. Implementations must not scan the data to compute it.
     *
     * @return the count, or empty if the provider does not track it
     */
    public default OptionalLong instanceCount() {
        return OptionalLong.empty();
    }

    /**
     * Determines whether {@link #instanceCount()} equals the result of the matching traversal at the time of the
     * call. If {@code false} the count may be an estimate or a periodically recomputed value.
     *
     * @return {@code true} if the count is exact
     */
    public default boolean isExactCount() {
        return false;
    }
}
