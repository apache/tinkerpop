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

import org.apache.tinkerpop.shaded.jackson.databind.JsonNode;
import org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.junit.Assert.fail;

/**
 * Runs kiro-cli.sh against a stub kiro-cli that writes a recorded stream and rewrites the agent file the way kiro-cli's
 * v3 engine does, so the driver's checks of the run can be tested without credentials or a running server.
 */
public class KiroCliDriverTest {

    private static final Path DRIVER = Paths.get("src/main/bin/kiro-cli.sh").toAbsolutePath();

    private static final String VERSION = "fluency-version: kiro-cli 0.0.0-stub (engine v3)";

    // answers --version, records each invocation, copies out the agent file as the driver wrote it, rewrites it as
    // the v3 engine does (then edits it further as STUB_CASE asks) and writes the stream the test left for it
    private static final String STUB = "#!/usr/bin/env bash\n" +
            "set -euo pipefail\n" +
            "echo \"$*\" >> \"$STUB_DIR/invocations\"\n" +
            "if [[ \"${1:-}\" == --version ]]; then echo 'kiro-cli 0.0.0-stub'; exit 0; fi\n" +
            "cat > /dev/null\n" +
            "agent=\"$KIRO_HOME/agents/fluency.json\"\n" +
            "cp \"$agent\" \"$STUB_DIR/written.json\"\n" +
            "cp \"$KIRO_HOME/settings/cli.json\" \"$STUB_DIR/settings.json\"\n" +
            "[[ \"${STUB_CASE:-}\" == sleep ]] && exec sleep 60\n" +
            "node -e '\n" +
            "  const fs = require(\"fs\");\n" +
            "  const [file, edit] = process.argv.slice(1);\n" +
            "  const agent = JSON.parse(fs.readFileSync(file, \"utf8\"));\n" +
            "  fs.writeFileSync(file + \".bak\", JSON.stringify(agent));\n" +
            "  agent.hooks = [];\n" +
            "  agent.kiroUpgrade = { from: \"v2\", by: \"kiro-cli 0.0.0-stub\" };\n" +
            "  agent.tools = [...agent.tools].sort();\n" +
            "  const rules = [];\n" +
            "  if (agent.tools.length > 0) {\n" +
            "    rules.push({ capability: \"mcp\", match: agent.tools.map((t) => t.slice(1)), effect: \"allow\" });\n" +
            "  }\n" +
            "  rules.push({ capability: \"fs_read\", match: [\"./**\"], effect: \"allow\" });\n" +
            "  agent.permissions = { rules };\n" +
            "  if (edit === \"drop-tool\") agent.tools.pop();\n" +
            "  if (edit === \"drop-allowed\") agent.allowedTools.pop();\n" +
            "  if (edit === \"add-tool\") agent.tools.push(\"@gremlin/translate_gremlin_query\");\n" +
            "  if (edit === \"add-allowed\") agent.allowedTools.push(\"@gremlin/translate_gremlin_query\");\n" +
            "  if (edit === \"drop-match\") rules[0].match.pop();\n" +
            "  if (edit === \"add-match\") rules[0].match.push(\"gremlin/translate_gremlin_query\");\n" +
            "  if (edit === \"add-server\") agent.mcpServers[\"creds-agent\"] = { command: \"creds-agent\", args: [] };\n" +
            "  if (edit === \"add-bash-rule\") rules.push({ capability: \"execute_bash\", match: [\"*\"], effect: \"allow\" });\n" +
            "  fs.writeFileSync(file, JSON.stringify(agent, null, 2));\n" +
            "' \"$agent\" \"${STUB_CASE:-}\"\n" +
            "cat \"$STUB_DIR/stream.jsonl\"\n" +
            "[[ \"${STUB_CASE:-}\" == exit-3 ]] && exit 3\n" +
            "exit 0\n";

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();

    private Path stubDir;
    private Path stub;
    private Path pkg;

    @BeforeClass
    public static void requireTools() {
        for (final String tool : Arrays.asList("bash", "node", "timeout")) {
            Assume.assumeTrue(tool + " is not on PATH", onPath(tool));
        }
    }

    @Before
    public void writeStubAndPackage() throws IOException {
        stubDir = folder.newFolder("stub").toPath();
        stub = stubDir.resolve("kiro-cli");
        Files.write(stub, STUB.getBytes(StandardCharsets.UTF_8));
        stub.toFile().setExecutable(true);
        pkg = folder.newFolder("gremlin-mcp").toPath();
        Files.write(pkg.resolve("package.json"),
                "{\"name\": \"gremlin-mcp\", \"version\": \"4.0.0-stub\"}\n".getBytes(StandardCharsets.UTF_8));
        Files.createDirectories(pkg.resolve("dist"));
        Files.write(pkg.resolve("dist/server.js"), new byte[0]);
    }

    @Test
    public void shouldAnswerWithTheTextAfterTheLastToolCall() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), text("Let me check. "),
                call("c1", "@gremlin/validate_gremlin_query", "gremlin"), callUpdate("c1"),
                thought("it is fine"), text("g.V()."), text("count()"), finished("success", "end_turn")),
                "", "--mcp-tools", "validate");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V().count()"));
        assertThat(r.fluency, is(Arrays.asList(version("validate"), "fluency-tools: validate_gremlin_query")));
    }

    @Test
    public void shouldListGremlinCallsAndNotLoads() throws Exception {
        final Result r = run(Arrays.asList(started("v3"),
                load("l1", "Tool Load", "get_graph_schema"), callUpdate("l1"),
                load("l2", "Tool Load", "validate_gremlin_query"), callUpdate("l2"),
                load("l3", "Load Resource", "translate_gremlin_query"),
                call("c1", "@gremlin/validate_gremlin_query", "gremlin"), callUpdate("c1"),
                text("g.V()"), finished("success", "end_turn")),
                "", "--mcp-tools", "schema,validate");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(version("schema,validate"), "fluency-tools: validate_gremlin_query")));
    }

    @Test
    public void shouldWriteAnEmptyToolsLineWhenTheAgentOnlyLoadedTools() throws Exception {
        final Result r = run(Arrays.asList(started("v3"),
                load("l1", "Tool Load", "validate_gremlin_query"), callUpdate("l1"),
                text("g.V()"), finished("success", "end_turn")),
                "", "--mcp-tools", "validate");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(version("validate"), "fluency-tools: ")));
    }

    @Test
    public void shouldListACallRepeatedWithTheSameIdOnce() throws Exception {
        final Result r = run(Arrays.asList(started("v3"),
                call("c1", "@gremlin/validate_gremlin_query", "gremlin"),
                call("c1", "@gremlin/validate_gremlin_query", "gremlin"), callUpdate("c1"),
                text("g.V()"), finished("success", "end_turn")),
                "", "--mcp-tools", "validate");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(version("validate"), "fluency-tools: validate_gremlin_query")));
    }

    @Test
    public void shouldWriteNoUsageLine() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), call("c1", "@gremlin/run_gremlin_query", "gremlin"),
                text("g.V()"), finished("success", "end_turn")), "", "--mcp");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(version("query,schema,docs,translate,validate"),
                "fluency-tools: run_gremlin_query")));
        assertThat(r.stderr.contains("fluency-usage"), is(false));
    }

    @Test
    public void shouldWriteAnEmptyToolsLineWhenTheAgentCalledNothingWithMcp() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), text("g.V()"), finished("success", "end_turn")),
                "", "--mcp-tools", "validate");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(version("validate"), "fluency-tools: ")));
    }

    @Test
    public void shouldWriteAnEmptyToolsLineWhenTheAgentCalledNothingWithoutMcp() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), text("g.V()"), finished("success", "end_turn")), "");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(VERSION, "fluency-tools: ")));
    }

    @Test
    public void shouldFailOnACallToAToolNotSelected() throws Exception {
        final Result r = run(passingWith(call("c1", "@gremlin/get_graph_schema", "gremlin")), "",
                "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "the agent called a gremlin-mcp tool it was not given: get_graph_schema");
    }

    @Test
    public void shouldFailOnAGremlinCallWithoutAToolName() throws Exception {
        final Result r = run(passingWith(call("c1", "validate_gremlin_query", "gremlin")), "",
                "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate",
                "kiro-cli reported a gremlin-mcp call without a tool name: validate_gremlin_query");
    }

    @Test
    public void shouldFailOnACallFromAnotherServer() throws Exception {
        final Result r = run(passingWith(call("c1", "@creds-agent/get_credentials", "creds-agent")), "",
                "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "the agent called a tool it was not given: @creds-agent/get_credentials");
    }

    @Test
    public void shouldFailOnABuiltInCall() throws Exception {
        final Result r = run(passingWith(builtIn("c1", "fs_read")), "", "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "the agent called a tool it was not given: fs_read");
    }

    @Test
    public void shouldFailOnALineThatIsNotJson() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), "warning: not json", text("g.V()"),
                finished("success", "end_turn")), "", "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "kiro-cli wrote a line that is not JSON: warning: not json");
    }

    @Test
    public void shouldFailWithoutRunFinished() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), text("g.V()")), "", "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "no result from kiro-cli");
    }

    @Test
    public void shouldReportTheToolsOfACancelledRun() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), call("c1", "@gremlin/validate_gremlin_query", "gremlin"),
                text("g.V()"), finished("cancelled", "cancelled")), "", "--mcp-tools", "validate");
        assertThat(r.exit, is(1));
        assertThat(r.stdout, is(""));
        assertThat(r.fluency, is(Arrays.asList(version("validate"), "fluency-tools: validate_gremlin_query")));
        assertThat(r.stderr, containsString("kiro-cli cancelled: cancelled"));
    }

    @Test
    public void shouldReportTheToolsWhenKiroCliExitsWithAnError() throws Exception {
        final Result r = run(passing(), "exit-3", "--mcp-tools", "validate");
        assertThat(r.exit, is(1));
        assertThat(r.stdout, is(""));
        assertThat(r.fluency, is(Arrays.asList(version("validate"), "fluency-tools: validate_gremlin_query")));
        assertThat(r.stderr, containsString("kiro-cli exited with 3\n"));
    }

    @Test
    public void shouldFailOnEngineV2() throws Exception {
        final Result r = run(Arrays.asList(started("v2"), text("g.V()"), finished("success", "end_turn")), "",
                "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "kiro-cli ran engine v2, not v3");
    }

    @Test
    public void shouldFailOnRunError() throws Exception {
        final Result r = run(Arrays.asList(started("v3"),
                "{\"type\":\"runError\",\"data\":{\"stage\":\"mcp\",\"message\":\"gremlin failed to start\"}}"),
                "", "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "kiro-cli mcp: gremlin failed to start");
    }

    @Test
    public void shouldFailOnAnAddedServer() throws Exception {
        final Result r = run(passing(), "add-server", "--mcp-tools", "validate");
        assertFailedWithoutTools(r, "validate", "does not match the servers and tools the driver configured: " +
                "mcpServers [\"gremlin\",\"creds-agent\"]");
    }

    @Test
    public void shouldFailOnAToolRemovedFromTools() throws Exception {
        final Result r = run(passing(), "drop-tool", "--mcp-tools", "schema");
        assertFailedWithoutTools(r, "schema", "configured: tools [\"@gremlin/get_graph_schema\"]");
    }

    @Test
    public void shouldFailOnAToolRemovedFromAllowedTools() throws Exception {
        final Result r = run(passing(), "drop-allowed", "--mcp-tools", "schema");
        assertFailedWithoutTools(r, "schema", "configured: allowedTools [\"@gremlin/get_graph_schema\"]");
    }

    @Test
    public void shouldFailOnAToolRemovedFromTheMcpPermission() throws Exception {
        final Result r = run(passing(), "drop-match", "--mcp-tools", "schema");
        assertFailedWithoutTools(r, "schema", "configured: mcp permissions [\"gremlin/get_graph_schema\"]");
    }

    @Test
    public void shouldFailOnAToolNotSelectedAddedToTheMcpPermission() throws Exception {
        final Result r = run(passing(), "add-match", "--mcp-tools", "schema");
        assertFailedWithoutTools(r, "schema", "configured: mcp permissions [\"gremlin/get_graph_schema\"," +
                "\"gremlin/refresh_schema_cache\",\"gremlin/translate_gremlin_query\"]");
    }

    @Test
    public void shouldFailOnAToolNotSelectedAddedToTools() throws Exception {
        final Result r = run(passing(), "add-tool", "--mcp-tools", "schema");
        assertFailedWithoutTools(r, "schema", "configured: tools [\"@gremlin/get_graph_schema\"," +
                "\"@gremlin/refresh_schema_cache\",\"@gremlin/translate_gremlin_query\"]");
    }

    @Test
    public void shouldFailOnAToolNotSelectedAddedToAllowedTools() throws Exception {
        final Result r = run(passing(), "add-allowed", "--mcp-tools", "schema");
        assertFailedWithoutTools(r, "schema", "configured: allowedTools [\"@gremlin/get_graph_schema\"," +
                "\"@gremlin/refresh_schema_cache\",\"@gremlin/translate_gremlin_query\"]");
    }

    @Test
    public void shouldAcceptABuiltInPermission() throws Exception {
        final Result r = run(passing(), "add-bash-rule", "--mcp-tools", "validate");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(version("validate"), "fluency-tools: validate_gremlin_query")));
    }

    @Test
    public void shouldWriteOnlyTheSelectedToolsAndPassTheGroups() throws Exception {
        final Result r = run(passing(), "", "--mcp-tools", "validate,query");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList(version("validate,query"), "fluency-tools: validate_gremlin_query")));

        final JsonNode agent = new ObjectMapper().readTree(stubDir.resolve("written.json").toFile());
        final List<String> tools = Arrays.asList("@gremlin/get_graph_status", "@gremlin/run_gremlin_query",
                "@gremlin/validate_gremlin_query");
        assertThat(strings(agent.get("tools")), is(tools));
        assertThat(strings(agent.get("allowedTools")), is(tools));
        final JsonNode gremlin = agent.get("mcpServers").get("gremlin");
        assertThat(gremlin.get("command").asText(), is("node"));
        assertThat(strings(gremlin.get("args")), is(Collections.singletonList(pkg + "/dist/server.js")));
        assertThat(gremlin.get("env").get("GREMLIN_MCP_TOOLS").asText(), is("validate,query"));
        assertThat(gremlin.get("env").get("GREMLIN_MCP_ENDPOINT").asText(), is("localhost:1/g"));
        assertThat(agent.get("includeMcpJson").asBoolean(true), is(false));
        assertThat(agent.get("resources").isArray(), is(true));
        assertThat(agent.get("resources").size(), is(0));

        final JsonNode settings = new ObjectMapper().readTree(stubDir.resolve("settings.json").toFile());
        assertThat(settings.path("chat.disableInheritingDefaultResources").isBoolean(), is(true));
        assertThat(settings.get("chat.disableInheritingDefaultResources").asBoolean(), is(true));
        assertThat(settings.path("app.disableAutoupdates").isBoolean(), is(true));
        assertThat(settings.get("app.disableAutoupdates").asBoolean(), is(true));
    }

    @Test
    public void shouldStopKiroCliAfterTheTimeout() throws Exception {
        final long start = System.nanoTime();
        final Result r = run(passing(), "sleep", Collections.singletonMap("FLUENCY_KIRO_TIMEOUT", "2"),
                "--mcp-tools", "validate");
        final long elapsed = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start);
        assertThat(r.exit, is(1));
        assertThat(r.stdout, is(""));
        assertThat(r.fluency, is(Collections.singletonList(version("validate"))));
        assertThat(r.stderr, containsString("kiro-cli timed out after 2s\n"));
        assertThat(elapsed, lessThan(20L));
    }

    @Test
    public void shouldRejectArgumentsBeforeRunningKiroCli() throws Exception {
        assertRejected(Collections.emptyMap(), "unknown argument: --bogus", "--bogus");
        assertRejected(Collections.emptyMap(), "--mcp-tools needs a list of tool groups", "--mcp-tools");
        assertRejected(Collections.emptyMap(), "--mcp-tools needs a list of tool groups", "--mcp-tools", "");
        assertRejected(Collections.emptyMap(), "unknown gremlin-mcp tool group: graph", "--mcp-tools", "graph");
        assertRejected(Collections.emptyMap(), "--mcp-tools selected no tools: ,", "--mcp-tools", ",");
        assertRejected(Collections.singletonMap("MODEL", null), "MODEL must name the model", "--mcp");
        assertRejected(Collections.singletonMap("FLUENCY_GREMLIN_ENDPOINT", null),
                "--mcp needs FLUENCY_GREMLIN_ENDPOINT", "--mcp");
        assertRejected(Collections.singletonMap("GREMLIN_MCP_PACKAGE", "./gremlin-mcp"),
                "GREMLIN_MCP_PACKAGE must be an absolute path: ./gremlin-mcp", "--mcp");
        assertRejected(Collections.singletonMap("FLUENCY_KIRO_TIMEOUT", "0"),
                "FLUENCY_KIRO_TIMEOUT must be a whole number of seconds: 0", "--mcp");
    }

    @Test
    public void shouldRejectKiroArgsThatChangeTheAgentBeforeRunningKiroCli() throws Exception {
        for (final String args : Arrays.asList("--agent other", "--model=x", "-a")) {
            final String word = args.split(" ")[0];
            assertRejected(Collections.singletonMap("FLUENCY_KIRO_ARGS", args), "FLUENCY_KIRO_ARGS must not set " +
                    word + "; the driver sets the agent, engine, model and output itself", "--mcp");
        }
    }

    @Test
    public void shouldWriteTheVersionLine() throws Exception {
        final Result r = run(Arrays.asList(started("v3"), text("g.V()"), finished("success", "end_turn")), "");
        assertThat(r.exit, is(0));
        assertThat(r.stdout, is("g.V()"));
        assertThat(r.fluency, is(Arrays.asList("fluency-version: kiro-cli 0.0.0-stub (engine v3)", "fluency-tools: ")));
        final Result mcp = run(passing(), "", "--mcp-tools", "validate");
        assertThat(mcp.exit, is(0));
        assertThat(mcp.stdout, is("g.V()"));
        assertThat(mcp.fluency, is(Arrays.asList("fluency-version: kiro-cli 0.0.0-stub (engine v3); gremlin-mcp " +
                "4.0.0-stub at " + pkg + "; tools validate", "fluency-tools: validate_gremlin_query")));
    }

    @Test
    public void shouldPrintNoAnswerWhenTheRunFailsItsCheck() throws Exception {
        // the stub wrote a whole answer, but the agent file it left gives the agent a second server
        final Result r = run(passing(), "add-server", "--mcp-tools", "validate");
        assertThat(r.exit, is(1));
        assertThat(r.stdout, is(""));
        assertThat(r.fluency, is(Collections.singletonList(version("validate"))));
    }

    private void assertFailedWithoutTools(final Result r, final String groups, final String message) {
        assertThat(r.exit, is(1));
        assertThat(r.stdout, is(""));
        assertThat(r.fluency, is(Collections.singletonList(version(groups))));
        assertThat(r.stderr, containsString(message));
    }

    private void assertRejected(final Map<String, String> env, final String message, final String... args)
            throws Exception {
        final Result r = run(passing(), "", env, args);
        assertThat(String.join(" ", args), r.exit, is(1));
        assertThat(r.stdout, is(""));
        assertThat(r.fluency, is(Collections.emptyList()));
        assertThat(r.stderr, containsString(message));
        assertThat(Files.exists(stubDir.resolve("invocations")), is(false));
    }

    private String version(final String groups) {
        return VERSION + "; gremlin-mcp 4.0.0-stub at " + pkg + "; tools " + groups;
    }

    private Result run(final List<String> stream, final String stubCase, final String... args) throws Exception {
        return run(stream, stubCase, Collections.emptyMap(), args);
    }

    private Result run(final List<String> stream, final String stubCase, final Map<String, String> env,
                       final String... args) throws Exception {
        Files.write(stubDir.resolve("stream.jsonl"), (String.join("\n", stream) + "\n").getBytes(StandardCharsets.UTF_8));
        final List<String> command = new ArrayList<>(Arrays.asList("bash", DRIVER.toString()));
        command.addAll(Arrays.asList(args));
        final ProcessBuilder builder = new ProcessBuilder(command);
        final Map<String, String> environment = builder.environment();
        environment.keySet().removeIf(k -> k.startsWith("FLUENCY_") || k.startsWith("GREMLIN_MCP_") ||
                k.startsWith("STUB_") || k.equals("KIRO_HOME") || k.equals("MODEL"));
        final Map<String, String> settings = new HashMap<>();
        settings.put("MODEL", "stub-model");
        settings.put("FLUENCY_KIRO_CLI", stub.toString());
        settings.put("GREMLIN_MCP_PACKAGE", pkg.toString());
        settings.put("FLUENCY_GREMLIN_ENDPOINT", "localhost:1/g");
        settings.put("STUB_DIR", stubDir.toString());
        settings.put("STUB_CASE", stubCase);
        settings.putAll(env);
        settings.forEach((k, v) -> {
            if (v == null) environment.remove(k);
            else environment.put(k, v);
        });
        final File out = folder.newFile();
        final File err = folder.newFile();
        builder.redirectOutput(out).redirectError(err);
        final Process process = builder.start();
        try (OutputStream stdin = process.getOutputStream()) {
            stdin.write("Write one Gremlin traversal that counts the vertices.\n".getBytes(StandardCharsets.UTF_8));
        }
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("kiro-cli.sh did not finish");
        }
        final String stderr = new String(Files.readAllBytes(err.toPath()), StandardCharsets.UTF_8);
        return new Result(process.exitValue(), new String(Files.readAllBytes(out.toPath()), StandardCharsets.UTF_8),
                stderr);
    }

    private static List<String> passing() {
        return passingWith(call("c1", "@gremlin/validate_gremlin_query", "gremlin"));
    }

    private static List<String> passingWith(final String call) {
        return Arrays.asList(started("v3"), call, text("g.V()"), finished("success", "end_turn"));
    }

    private static String started(final String engine) {
        return "{\"type\":\"runStarted\",\"data\":{\"sessionId\":\"s1\",\"engine\":\"" + engine + "\"}}";
    }

    private static String update(final String update) {
        return "{\"type\":\"sessionUpdate\",\"data\":{\"sessionId\":\"s1\",\"update\":" + update + "}}";
    }

    private static String call(final String id, final String title, final String server) {
        return update("{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"" + id + "\",\"title\":\"" + title +
                "\",\"kind\":\"other\",\"status\":\"pending\",\"rawInput\":{\"query\":\"g.V()\"}," +
                "\"_meta\":{\"kiro\":{\"serverName\":\"" + server + "\"}}}");
    }

    private static String load(final String id, final String title, final String tool) {
        return update("{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"" + id + "\",\"title\":\"" + title +
                "\",\"kind\":\"other\",\"status\":\"pending\",\"rawInput\":{\"id\":\"tool::gremlin::" + tool +
                "\"}}");
    }

    private static String builtIn(final String id, final String title) {
        return update("{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"" + id + "\",\"title\":\"" + title +
                "\",\"kind\":\"read\",\"status\":\"pending\",\"rawInput\":{\"path\":\".\"}}");
    }

    private static String callUpdate(final String id) {
        return update("{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"" + id +
                "\",\"status\":\"completed\"}");
    }

    private static String text(final String text) {
        return update("{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"type\":\"text\",\"text\":\"" +
                text + "\"}}");
    }

    private static String thought(final String text) {
        return update("{\"sessionUpdate\":\"agent_thought_chunk\",\"content\":{\"type\":\"text\",\"text\":\"" +
                text + "\"}}");
    }

    private static String finished(final String status, final String stopReason) {
        return "{\"type\":\"runFinished\",\"data\":{\"sessionId\":\"s1\",\"status\":\"" + status +
                "\",\"stopReason\":\"" + stopReason + "\"}}";
    }

    private static List<String> strings(final JsonNode array) {
        final List<String> values = new ArrayList<>();
        array.forEach(v -> values.add(v.asText()));
        return values;
    }

    private static boolean onPath(final String tool) {
        final String path = System.getenv("PATH");
        if (path == null) return false;
        return Arrays.stream(path.split(File.pathSeparator)).
                map(dir -> new File(dir, tool)).anyMatch(f -> f.isFile() && f.canExecute());
    }

    private static final class Result {
        private final int exit;
        private final String stdout;
        private final String stderr;
        private final List<String> fluency;

        private Result(final int exit, final String stdout, final String stderr) {
            this.exit = exit;
            this.stdout = stdout;
            this.stderr = stderr;
            this.fluency = Arrays.stream(stderr.split("\n")).filter(l -> l.startsWith("fluency-")).
                    collect(Collectors.toList());
        }
    }
}
