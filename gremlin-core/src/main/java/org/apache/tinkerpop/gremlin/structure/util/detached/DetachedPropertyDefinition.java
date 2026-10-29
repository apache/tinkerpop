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

import java.util.List;
import java.util.OptionalLong;

/**
 * A read-only {@link PropertyDefinition} that is disconnected from a graph, typically the result of deserializing a
 * {@link org.apache.tinkerpop.gremlin.structure.GraphSchema}. It holds its constraints and the instance count that
 * was read when it was serialized.
 */
public class DetachedPropertyDefinition extends DetachedVertex implements PropertyDefinition {

    private final Long instanceCount;
    private final boolean exactCount;

    /**
     * @param id            the id of the definition
     * @param name          the property key it describes, which is its label
     * @param properties    its constraints
     * @param instanceCount its count, or {@code null} if not tracked
     * @param exactCount    whether the count is exact
     */
    public DetachedPropertyDefinition(final Object id, final String name, final List<? extends VertexProperty> properties,
                                      final Long instanceCount, final boolean exactCount) {
        super(id, name, (List<VertexProperty>) null);
        DetachedSchemaHelper.addProperties(this, properties);
        this.instanceCount = instanceCount;
        this.exactCount = exactCount;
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
