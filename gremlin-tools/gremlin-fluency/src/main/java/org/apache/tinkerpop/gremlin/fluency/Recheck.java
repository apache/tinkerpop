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

import org.apache.tinkerpop.shaded.jackson.core.type.TypeReference;
import org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Runs the differential pass again over the passing attempts of a finished run, without calling any agent, and writes
 * the result as a new run beside it with its own snapshot and report. It is for a run whose verified pass rate was
 * found by a {@link Differential} or {@link Perturber} that has since been fixed. The attempts, their traversals and
 * how they were scored are kept as they were; only what the differential found for each pass changes. The scenarios
 * are those of the current corpus, so a pass whose scenario has since been removed is left with what it had, and the
 * new {@code run.json} names the run it came from and the commit that checked it again.
 */
public final class Recheck {
    private static final ObjectMapper mapper = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP = new TypeReference<Map<String, Object>>() {};
    private static final DateTimeFormatter RUN_ID = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");

    private Recheck() {}

    public static void main(final String[] args) throws IOException {
        if (args.length != 1) {
            System.err.println("Usage: Recheck <run-directory>");
            System.exit(1);
        }
        final Path rechecked = recheck(Paths.get(args[0]));
        System.out.println("Wrote the checked run, its snapshot and report to " + rechecked.toAbsolutePath());
    }

    /**
     * Checks the run in the directory again into a new directory beside it, named after the original run with the
     * time of the check, and returns that directory.
     */
    public static Path recheck(final Path runDir) throws IOException {
        final Map<String, Object> run = mapper.readValue(runDir.resolve("run.json").toFile(), MAP);
        final String runId = String.valueOf(run.get("runId"));
        final String checkId = runId + "-recheck-" + LocalDateTime.now().format(RUN_ID);
        final Path out = runDir.toAbsolutePath().getParent().resolve(checkId);
        Files.createDirectories(out);

        @SuppressWarnings("unchecked")
        final List<Number> seeds = (List<Number>) run.get("seeds");
        final Differential differential = new Differential(
                seeds.stream().map(Number::longValue).collect(Collectors.toList()),
                Duration.parse(String.valueOf(run.get("traversalTimeout"))));
        final Map<String, IntentScenario> scenarios = Corpus.fromClasspath().getScenarios().stream().
                collect(Collectors.toMap(IntentScenario::getName, Function.identity(), (a, b) -> a));

        final List<Map<String, Object>> rows = new ArrayList<>();
        for (String line : Files.readAllLines(runDir.resolve("attempts.jsonl"), StandardCharsets.UTF_8)) {
            if (!line.trim().isEmpty()) rows.add(mapper.readValue(line, MAP));
        }
        try (BufferedWriter writer = Files.newBufferedWriter(out.resolve("attempts.jsonl"), StandardCharsets.UTF_8)) {
            for (Map<String, Object> row : recheck(rows, scenarios::get, differential)) {
                writer.write(mapper.writeValueAsString(row));
                writer.newLine();
            }
        }

        final Map<String, Object> from = new LinkedHashMap<>();
        from.put("runId", runId);
        from.put("git", run.get("git"));
        final Map<String, Object> checked = new LinkedHashMap<>(run);
        checked.put("runId", checkId);
        checked.put("git", FluencyRunner.git());
        checked.put("recheckOf", from);
        mapper.writerWithDefaultPrettyPrinter().writeValue(out.resolve("run.json").toFile(), checked);
        if (Files.exists(runDir.resolve("matrix.yaml")))
            Files.copy(runDir.resolve("matrix.yaml"), out.resolve("matrix.yaml"));

        Snapshot.write(out);
        return out;
    }

    /**
     * The rows with the differential pass run again for each one that passed and whose scenario the lookup finds.
     * Every other row, and every other field, is returned as it was.
     */
    static List<Map<String, Object>> recheck(final List<Map<String, Object>> rows,
                                             final Function<String, IntentScenario> scenarios,
                                             final Differential differential) {
        final List<Map<String, Object>> checked = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            final IntentScenario scenario = scenarios.apply(String.valueOf(row.get("scenario")));
            if (!Outcome.PASS.name().equals(row.get("outcome")) || null == scenario) {
                checked.add(row);
                continue;
            }
            System.err.printf("checking %s on perturbed graphs%n", row.get("attempt"));
            final ScoredAttempt attempt = differential.check(new ScoredAttempt(new Candidate(scenario,
                    String.valueOf(row.get("attempt")), String.valueOf(row.get("traversal"))), Outcome.PASS, null));
            final Map<String, Object> updated = new LinkedHashMap<>(row);
            updated.put("differential", null == attempt.getDifferential() ? null : attempt.getDifferential().name());
            updated.put("differentialDetail", attempt.getDifferentialDetail());
            checked.add(updated);
        }
        return checked;
    }
}
