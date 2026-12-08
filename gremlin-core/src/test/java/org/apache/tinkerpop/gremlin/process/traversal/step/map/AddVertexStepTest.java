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

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import java.util.stream.Collectors;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.tinkerpop.gremlin.TestDataBuilder;
import org.apache.tinkerpop.gremlin.process.traversal.Pop;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.DefaultGraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.process.traversal.step.GValue;
import org.apache.tinkerpop.gremlin.process.traversal.step.GValueStepTest;
import org.apache.tinkerpop.gremlin.process.traversal.step.PopContaining;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.apache.tinkerpop.gremlin.structure.util.empty.EmptyGraph;
import org.apache.tinkerpop.gremlin.util.function.TraverserSetSupplier;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AddVertexStepTest extends GValueStepTest {

    @Override
    protected List<Traversal> getTraversals() {
        return Arrays.asList(
                __.addV("knows").property("a", "b"),
                __.addV("created").property("a", "b"),
                __.addV("knows").property("a", "b").property("c", "e"),
                __.addV("knows").property("c", "e"),
                __.addV(GValue.of("label", "knows")).property("a", "b"),
                __.addV(GValue.of("label", "created")).property("a", GValue.of("prop", "b")),
                __.addV(GValue.of("label", "knows")).property("a", GValue.of("prop1", "b")).property("c", GValue.of("prop2", "e")),
                __.addV(GValue.of("l1", "person"), GValue.of("l2", "employee")).property("a", "b")
        );
    }

    @Override
    protected List<Pair<Traversal, Set<String>>> getGValueTraversals() {
        return List.of(
                Pair.of(__.addV(GValue.of("label", "knows")).property("a", "b"), Set.of("label")),
                Pair.of(__.addV(GValue.of("label", "created")).property("a", GValue.of("prop", "b")), Set.of("label", "prop")),
                Pair.of(__.addV(GValue.of("label", "knows")).property("a", GValue.of("prop1", "b")).property("c", GValue.of("prop2", "e")), Set.of("label", "prop1", "prop2")),
                Pair.of(__.addV(GValue.of("l1", "person"), GValue.of("l2", "employee")), Set.of("l1", "l2")),
                Pair.of(__.addV(GValue.of("l1", "person"), GValue.of("l2", "employee"), GValue.of("l3", "manager")), Set.of("l1", "l2", "l3"))
        );
    }


    @Test
    public void shouldRemoveElementIdFromAddVertexStep() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setElementId("vertex123");
        assertEquals("vertex123", step.getElementId());

        assertTrue(step.removeElementId());
        assertNull(step.getElementId());
    }

    @Test
    public void shouldRemoveElementIdFromAddVertexStepWhenIdIsNull() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        assertNull(step.getElementId());

        assertFalse(step.removeElementId());
        assertNull(step.getElementId());
    }

    @Test
    public void shouldRemoveElementIdFromAddVertexStepPlaceholder() {
        final AddVertexStepPlaceholder<Object> step = new AddVertexStepPlaceholder<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setElementId("placeholderVertex123");
        assertEquals("placeholderVertex123", step.getElementId());

        assertTrue(step.removeElementId());
        assertNull(step.getElementId());
    }

    @Test
    public void shouldRemoveElementIdFromAddVertexStepPlaceholderWithGValue() {
        final AddVertexStepPlaceholder<Object> step = new AddVertexStepPlaceholder<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setElementId(GValue.of("vertexId", "gvalueVertex123"));
        assertEquals("gvalueVertex123", step.getElementId());

        assertTrue(step.removeElementId());
        assertNull(step.getElementId());
    }

    @Test
    public void shouldPreserveOtherPropertiesWhenRemovingElementId() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setElementId("vertex123");
        step.addProperty("name", "marko");
        step.addProperty("age", 29);

        assertEquals("vertex123", step.getElementId());
        assertTrue(step.getProperties().containsKey("name"));
        assertTrue(step.getProperties().containsKey("age"));

        assertTrue(step.removeElementId());
        assertNull(step.getElementId());
        assertTrue(step.getProperties().containsKey("name"));
        assertTrue(step.getProperties().containsKey("age"));
        assertEquals("marko", step.getProperties().get("name").get(0));
        assertEquals(29, step.getProperties().get("age").get(0));
    }

    @Test
    public void shouldAllowMultipleCallsToRemoveElementId() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setElementId("vertex123");
        assertEquals("vertex123", step.getElementId());

        assertTrue(step.removeElementId());
        assertFalse(step.removeElementId());
        assertFalse(step.removeElementId());

        // no exception thrown
        assertNull(step.getElementId());
    }

    @Test
    public void shouldRemoveElementIdAndAllowResetting() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setElementId("originalId");
        assertEquals("originalId", step.getElementId());

        assertTrue(step.removeElementId());
        assertNull(step.getElementId());

        step.setElementId("newId");
        assertEquals("newId", step.getElementId());
    }

    @Test
    public void shouldRemoveExistingPropertyFromAddVertexStep() {
        // Given: AddVertexStep with properties
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.addProperty("name", "marko");
        step.addProperty("age", 29);

        assertTrue(step.getProperties().containsKey("name"));
        assertTrue(step.getProperties().containsKey("age"));

        assertTrue(step.removeProperty("name"));
        assertFalse(step.getProperties().containsKey("name"));
        assertTrue(step.getProperties().containsKey("age"));
        assertFalse(step.removeProperty("name"));
    }

    @Test
    public void shouldReturnFalseWhenRemovingNonExistentPropertyFromAddVertexStep() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");

        step.addProperty("name", "marko");
        assertFalse(step.removeProperty("nonExistent"));
        assertTrue(step.getProperties().containsKey("name"));
    }

    @Test
    public void shouldRemoveExistingPropertyFromAddVertexStepPlaceholder() {
        final AddVertexStepPlaceholder<Object> step = new AddVertexStepPlaceholder<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.addProperty("name", GValue.of("vadas"));
        step.addProperty("age", GValue.of(27));

        assertTrue(step.removeProperty("name"));
        assertFalse(step.getPropertiesWithGValues().containsKey("name"));
        assertTrue(step.getPropertiesWithGValues().containsKey("age"));
        assertFalse(step.removeProperty("name"));
    }

    @Test
    public void shouldRemovePropertyAndAllowReAdding() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.addProperty("name", "originalValue");
        assertTrue(step.removeProperty("name"));

        step.addProperty("name", "newValue");
        assertTrue(step.getProperties().containsKey("name"));
        assertEquals("newValue", step.getProperties().get("name").get(0));
    }

    @Test
    public void shouldRemovePropertyWithMultipleValues() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.addProperty("skill", "java");
        step.addProperty("skill", "python");
        step.addProperty("skill", "gremlin");

        assertEquals(3, step.getProperties().get("skill").size());
        assertTrue(step.removeProperty("skill"));
        assertFalse(step.getProperties().containsKey("skill"));
    }

    @Test
    public void shouldDefaultTheLabelIfNullString() {
        final Traversal.Admin t = mock(Traversal.Admin.class);
        when(t.getTraverserSetSupplier()).thenReturn(TraverserSetSupplier.instance());
        final AddVertexStartStep starStep = new AddVertexStartStep(t, (String) null);
        assertEquals(Vertex.DEFAULT_LABEL, starStep.getLabel());
        final AddVertexStep step = new AddVertexStep(t, (String) null);
        assertEquals(Vertex.DEFAULT_LABEL, starStep.getLabel());
    }

    @Test
    public void shouldDefaultTheLabelIfNullTraversal() {
        final Traversal.Admin t = mock(Traversal.Admin.class);
        when(t.getTraverserSetSupplier()).thenReturn(TraverserSetSupplier.instance());
        final AddVertexStartStep starStep = new AddVertexStartStep(t, (Traversal<?, ?>) null);
        assertEquals(Vertex.DEFAULT_LABEL, starStep.getLabel());
        final AddVertexStep step = new AddVertexStep(t, (String) null);
        assertEquals(Vertex.DEFAULT_LABEL, starStep.getLabel());
    }

    @Test
    public void shouldObtainPopInstructions() {
        // Vertex Step Test
        final AddVertexStep addVertexStep = new AddVertexStep(__.identity().asAdmin(),
                (Traversal.Admin) __.select(Pop.first, "b").select("a").select(Pop.last, "c"));

        final HashSet<PopContaining.PopInstruction> expectedOutput = TestDataBuilder.createPopInstructionSet(
                new Object[]{"b", Pop.first},
                new Object[]{"a", Pop.last},
                new Object[]{"c", Pop.last}
        );

        assertEquals(addVertexStep.getPopInstructions(), expectedOutput);

        // Vertex Start Step Test
        final AddVertexStartStep addVertexStartStep = new AddVertexStartStep(__.identity().asAdmin(),
                __.select(Pop.first, "b").select("a").select(Pop.last, "c"));

        assertEquals(addVertexStartStep.getPopInstructions(), expectedOutput);
    }

    @Test
    public void getLabelShouldPinVariable() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals("person", ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).getLabel());
        verifyVariables(traversal, Set.of("label"), Set.of("id", "a"));
    }

    @Test
    public void getLabelAsGValueShouldNotPinVariable() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals(GValue.of("label", "person"), ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).getLabelWithGValue());
        verifyVariables(traversal, Set.of(), Set.of("label", "id", "a"));
    }
    
    @Test
    public void getLabelFromConcreteStep() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals("person", ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).asConcreteStep().getLabel());
        verifyVariables(traversal, Set.of(), Set.of("label", "id", "a"));
    }

    @Test
    public void getElementIdShouldPinVariable() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals("1234", ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).getElementId());
        verifyVariables(traversal, Set.of("id"), Set.of("label", "a"));
    }

    @Test
    public void getElementIdAsGValueShouldNotPinVariable() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals(GValue.of("id", "1234"), ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).getElementIdWithGValue());
        verifyVariables(traversal, Set.of(), Set.of("label", "id", "a"));
    }

    @Test
    public void getElementIdFromConcreteStep() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals("1234", ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).asConcreteStep().getElementId());
    }

    @Test
    public void getPropertiesShouldPinVariable() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals(List.of(29), ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).getProperties().get("age"));
        verifyVariables(traversal, Set.of("a"), Set.of("label", "id"));
    }

    @Test
    public void getPropertiesWithGValuesShouldNotPinVariable() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals(List.of(GValue.of("a", 29)), ((AddVertexStepPlaceholder) traversal.getSteps().get(0))
                .getPropertiesWithGValues().get("age"));
        verifyVariables(traversal, Set.of(), Set.of("label", "id", "a"));
    }

    @Test
    public void getPropertiesFromConcreteStep() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        assertEquals(List.of(29), ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).asConcreteStep().getProperties().get("age"));
    }

    @Test
    public void getGValuesShouldReturnAllGValues() {
        GraphTraversal.Admin<Object, Vertex> traversal = getAddPersonGValueTraversal();
        Collection<GValue<?>> gValues = ((AddVertexStepPlaceholder) traversal.getSteps().get(0)).getGValues();
        assertEquals(3, gValues.size());
        assertTrue(gValues.stream().map(GValue::getName).collect(Collectors.toList())
                .containsAll(List.of("label", "id", "a")));
    }

    @Test
    public void getGValuesNoneShouldReturnEmptyCollection() {
        GraphTraversal.Admin<Object, Vertex> traversal = __.addV("person")
                .property(T.id, "1234")
                .property("age", 29)
                .asAdmin();
        assertTrue(((AddVertexStepPlaceholder) traversal.getSteps().get(0)).getGValues().isEmpty());
    }

    @Test
    public void configuringShouldNotSetProperties() {
        AddVertexStep<?> step = new AddVertexStep<>(new DefaultGraphTraversal(), "Vertex");
        step.configure("key", "option");
        step.addProperty("prop", "value");
        assertEquals(Map.of("prop", List.of("value")), step.getProperties());
        assertEquals(List.of("option"), step.getParameters().get("key", () -> null));
    }

    private GraphTraversal.Admin<Object, Vertex> getAddPersonGValueTraversal() {
        return __.addV(GValue.of("label", "person"))
                .property(T.id, GValue.of("id", "1234"))
                .property("age", GValue.of("a", 29))
                .asAdmin();
    }

    // --- Multi-label GValue tests ---

    @Test
    public void multiLabelGValuesShouldSurviveParsing() {
        GraphTraversal.Admin<Object, Vertex> traversal = getMultiLabelGValueTraversal();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        assertTrue(step.isParameterized());
        Collection<GValue<?>> gValues = step.getGValues();
        assertEquals(2, gValues.size());
        assertTrue(gValues.stream().map(GValue::getName).collect(Collectors.toList())
                .containsAll(List.of("l1", "l2")));
    }

    @Test
    public void multiLabelGetLabelShouldPinVariables() {
        GraphTraversal.Admin<Object, Vertex> traversal = getMultiLabelGValueTraversal();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        final Object resolved = step.getLabel();
        assertTrue(resolved instanceof Set);
        assertEquals(Set.of("person", "employee"), resolved);
        verifyVariables(traversal, Set.of("l1", "l2"), Set.of());
    }

    @Test
    public void multiLabelGetLabelWithGValueShouldNotPin() {
        GraphTraversal.Admin<Object, Vertex> traversal = getMultiLabelGValueTraversal();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        final Object raw = step.getLabelWithGValue();
        assertTrue(raw instanceof Set);
        final Set<?> rawSet = (Set<?>) raw;
        assertEquals(2, rawSet.size());
        assertTrue(rawSet.contains(GValue.of("l1", "person")));
        assertTrue(rawSet.contains(GValue.of("l2", "employee")));
        verifyVariables(traversal, Set.of(), Set.of("l1", "l2"));
    }

    @Test
    public void multiLabelUpdateVariableShouldSubstitute() {
        GraphTraversal.Admin<Object, Vertex> traversal = getMultiLabelGValueTraversal();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        step.updateVariable("l1", "worker");
        final Object resolved = step.getLabel();
        assertTrue(resolved instanceof Set);
        assertEquals(Set.of("worker", "employee"), resolved);
    }

    @Test
    public void multiLabelConcreteStepShouldResolveLabels() {
        GraphTraversal.Admin<Object, Vertex> traversal = getMultiLabelGValueTraversal();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        final AddVertexStep<?> concrete = step.asConcreteStep();
        final Object concreteLabel = concrete.getLabel();
        assertTrue(concreteLabel instanceof Set);
        assertEquals(Set.of("person", "employee"), concreteLabel);
    }

    @Test
    public void multiLabelCloneShouldPreserveGValues() {
        GraphTraversal.Admin<Object, Vertex> traversal = getMultiLabelGValueTraversal();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        final AddVertexStepPlaceholder<?> cloned = (AddVertexStepPlaceholder<?>) step.clone();
        // Verify clone has independent GValues by modifying clone and checking original is unaffected
        cloned.updateVariable("l1", "cloned-label");
        // Original should be unchanged - use getLabelWithGValue to avoid pinning
        final Object originalRaw = step.getLabelWithGValue();
        assertTrue(originalRaw instanceof Set);
        final Set<?> originalSet = (Set<?>) originalRaw;
        assertTrue(originalSet.contains(GValue.of("l1", "person")));
        assertTrue(originalSet.contains(GValue.of("l2", "employee")));
        // Clone should reflect the update
        final Object clonedRaw = cloned.getLabelWithGValue();
        assertTrue(clonedRaw instanceof Set);
        final Set<?> clonedSet = (Set<?>) clonedRaw;
        assertTrue(clonedSet.contains(GValue.of("l1", "cloned-label")));
        assertTrue(clonedSet.contains(GValue.of("l2", "employee")));
    }

    @Test
    public void multiLabelWithThreeGValueLabels() {
        GraphTraversal.Admin<Object, Vertex> traversal = __.addV(
                GValue.of("l1", "person"),
                GValue.of("l2", "employee"),
                GValue.of("l3", "manager")).asAdmin();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        assertTrue(step.isParameterized());
        Collection<GValue<?>> gValues = step.getGValues();
        assertEquals(3, gValues.size());
        assertTrue(gValues.stream().map(GValue::getName).collect(Collectors.toList())
                .containsAll(List.of("l1", "l2", "l3")));
        final Object resolved = step.getLabel();
        assertTrue(resolved instanceof Set);
        assertEquals(Set.of("person", "employee", "manager"), resolved);
    }

    private GraphTraversal.Admin<Object, Vertex> getMultiLabelGValueTraversal() {
        return __.addV(GValue.of("l1", "person"), GValue.of("l2", "employee")).asAdmin();
    }

    @Test
    public void shouldResetLabelWhenEmptyCollectionSetAfterLabel() {
        // an empty label collection overwrites any label already set, deterministically, regardless of call order
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setLabel(List.of());
        assertEquals(Vertex.DEFAULT_LABEL, step.getLabel());
        assertFalse(step.hasUserProvidedLabel());
    }

    @Test
    public void shouldSetLabelAfterEmptyCollection() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setLabel(List.of());       // resets to no-label
        step.setLabel("manager");       // allowed because the prior label was reset
        assertEquals("manager", step.getLabel());
        assertTrue(step.hasUserProvidedLabel());
    }

    @Test
    public void shouldStayUnlabeledWhenEmptyCollectionSetTwice() {
        final AddVertexStep<Object> step = new AddVertexStep<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setLabel(List.of());
        step.setLabel(List.of());
        assertEquals(Vertex.DEFAULT_LABEL, step.getLabel());
        assertFalse(step.hasUserProvidedLabel());
    }

    @Test
    public void shouldResetLabelWhenEmptyCollectionSetAfterLabelOnPlaceholder() {
        final AddVertexStepPlaceholder<Object> step = new AddVertexStepPlaceholder<>(
                new DefaultGraphTraversal<>(EmptyGraph.instance()).asAdmin(), "person");
        step.setLabel(List.of());
        assertEquals(Vertex.DEFAULT_LABEL, step.getLabel());
        assertFalse(step.hasUserProvidedLabel());
    }

    @Test
    public void shouldRouteLabelsTokenPropertyWithGValueToLabel() {
        // property(T.labels, <GValue>) must route to the label (not be stored as a property) and
        // resolve/pin the GValue exactly as the T.label path does, confirming GValue symmetry.
        final GraphTraversal.Admin<Object, Vertex> traversal =
                __.addV().property(T.labels, GValue.of("l1", Set.of("person", "employee"))).asAdmin();
        final AddVertexStepPlaceholder<?> step = (AddVertexStepPlaceholder<?>) traversal.getSteps().get(0);
        final Object resolved = step.getLabel();
        assertTrue(resolved instanceof Set);
        assertEquals(Set.of("person", "employee"), resolved);
        assertFalse(step.getProperties().containsKey(T.labels));
        assertFalse(step.getProperties().containsKey(T.label));
        verifyVariables(traversal, Set.of("l1"), Set.of());
    }

    @Test
    public void shouldRejectNonStringLabelValue() {
        for (final Object bad : Arrays.asList(5, Set.of(1), Arrays.asList("ok", 3), GValue.of("x", 1))) {
            try {
                __.addV().property(T.labels, bad);
                fail("Should have rejected label value " + bad);
            } catch (IllegalArgumentException ex) {
                assertTrue(ex.getMessage(), ex.getMessage().startsWith("A label"));
            }
        }
    }
}
