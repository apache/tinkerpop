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
package org.apache.tinkerpop.gremlin.process.traversal.step.map;

import org.apache.tinkerpop.gremlin.process.traversal.Step;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.Traverser;
import org.apache.tinkerpop.gremlin.process.traversal.step.util.AbstractStep;
import org.apache.tinkerpop.gremlin.process.traversal.util.FastNoSuchElementException;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.GraphSchema;
import org.apache.tinkerpop.gremlin.structure.util.StringFactory;

/**
 * The start step of {@code g.schema()}. It emits exactly one result, the {@link GraphSchema} returned by
 * {@link Graph#schema()} for the graph of the traversal, and fails with {@link Graph.Exceptions#schemaNotSupported()}
 * on a graph that does not support schema.
 */
public final class SchemaStep<S> extends AbstractStep<S, GraphSchema> {

    private boolean first = true;

    public SchemaStep(final Traversal.Admin traversal) {
        super(traversal);
    }

    @Override
    protected Traverser.Admin<GraphSchema> processNextStart() {
        if (!this.first) throw FastNoSuchElementException.instance();
        this.first = false;

        final Graph graph = (Graph) this.traversal.getGraph().orElse(null);
        if (null == graph) throw new IllegalStateException("g.schema() requires a graph to read the schema from");
        if (!graph.features().graph().supportsSchema()) throw Graph.Exceptions.schemaNotSupported();
        return this.getTraversal().getTraverserGenerator().generate(graph.schema(), (Step) this, 1L);
    }

    @Override
    public void reset() {
        super.reset();
        this.first = true;
    }

    @Override
    public SchemaStep<S> clone() {
        final SchemaStep<S> clone = (SchemaStep<S>) super.clone();
        clone.first = true;
        return clone;
    }

    /**
     * Two schema steps are equal when they carry the same labels, since the step has no other state that affects its
     * result.
     */
    @Override
    public boolean equals(final Object other) {
        if (this == other) return true;
        if (null == other || other.getClass() != this.getClass()) return false;
        return this.getLabels().equals(((SchemaStep<?>) other).getLabels());
    }

    @Override
    public int hashCode() {
        return this.getClass().hashCode() ^ this.getLabels().hashCode();
    }

    @Override
    public String toString() {
        return StringFactory.stepString(this);
    }
}
