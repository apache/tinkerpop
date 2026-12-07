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
package org.apache.tinkerpop.gremlin.fluency;

import org.junit.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class RecheckTest {

    private static Map<String, Object> row(final String scenario, final String outcome, final String traversal) {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("setup", "s");
        row.put("scenario", scenario);
        row.put("attempt", scenario + "#s#1");
        row.put("outcome", outcome);
        row.put("differential", "STALE");
        row.put("differentialDetail", "found by an older check");
        row.put("traversal", traversal);
        row.put("driverMillis", 42);
        return row;
    }

    @Test
    public void shouldCheckOnlyThePassesWhoseScenarioIsStillInTheCorpus() {
        final List<Map<String, Object>> rows = Arrays.asList(
                row("g_VX1X_out", "PASS", "g.V(vid1).out().property(\"seen\",true)"),
                row("g_VX1X_out", "PASS", "g.V(vid1).outE().inV()"),
                row("g_VX1X_out", "WRONG_RESULT", "g.V(vid1).in()"),
                row("g_noSuchScenario", "PASS", "g.V()"));
        final List<Map<String, Object>> checked = Recheck.recheck(rows, CorpusTest::findOrNull,
                new Differential(Arrays.asList(1L, 2L, 3L), Duration.ofSeconds(30)));

        assertThat(checked.get(0).get("differential"), is("STATE_MISMATCH"));
        assertThat(checked.get(1).get("differential"), is("AGREES"));
        assertThat(checked.get(1).get("differentialDetail"), is(nullValue()));
        // every other field of a checked row is kept
        assertThat(checked.get(1).get("driverMillis"), is(42));
        assertThat(checked.get(1).get("traversal"), is("g.V(vid1).outE().inV()"));
        // a row that did not pass, or whose scenario is gone, is left as it was
        assertThat(checked.get(2), is(rows.get(2)));
        assertThat(checked.get(3), is(rows.get(3)));
    }
}
