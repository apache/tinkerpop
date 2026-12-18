#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# A gremlin-fluency driver for kiro-cli. It reads the prompt on stdin and prints the traversal on stdout, and
# reports the tools the agent called on stderr. kiro-cli reports no token counts, so it writes no usage line.
#
#   MODEL         the model to use, required
#   --mcp         give the agent gremlin-mcp, pointed at FLUENCY_GREMLIN_ENDPOINT, with all of its tools
#   --mcp-tools <groups>  give the agent gremlin-mcp with only the tools in a comma-separated list of groups:
#                 query (run_gremlin_query, get_graph_status), schema (get_graph_schema, refresh_schema_cache),
#                 docs (search_gremlin_docs, get_gremlin_doc_page), translate (format_gremlin_query,
#                 translate_gremlin_query) and validate (validate_gremlin_query). gremlin-mcp is started with
#                 GREMLIN_MCP_TOOLS set to the selected groups, so it registers only their tools, and the agent
#                 is given only those tools.
#   GREMLIN_MCP_PACKAGE  which gremlin-mcp --mcp runs: an npm package spec run with npx, such as
#                 gremlin-mcp@4.0.0-beta.3, or the absolute path to a built gremlin-mcp checkout, run with node. It
#                 defaults to the unpinned gremlin-mcp, whose version can change between runs.
#   FLUENCY_KIRO_CLI  the kiro-cli executable, kiro-cli on PATH by default. A wrapper that adds MCP servers or
#                 tools to the agent makes every attempt fail, so point it at the kiro-cli executable itself.
#   FLUENCY_KIRO_TIMEOUT  stop kiro-cli after this many seconds and fail the attempt; unset, there is no limit.
#
# kiro-cli runs with its v3 agent engine in a temporary KIRO_HOME that holds only an agent file written here, so no
# user-level agent, MCP server, steering or default resource is loaded. The agent gets no built-in tools and no MCP
# servers but the one passed here. The real HOME is kept for the sign-in. Set FLUENCY_KIRO_ARGS to pass further
# arguments to kiro-cli chat; it must not set the agent, engine, model, output or anything else that changes what
# the agent can reach.

set -euo pipefail

: "${MODEL:?MODEL must name the model}"

kiro="${FLUENCY_KIRO_CLI:-kiro-cli}"

mcp=false
groups="query,schema,docs,translate,validate"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mcp) mcp=true; shift ;;
    --mcp-tools)
      [[ $# -ge 2 && -n "$2" ]] || { echo "--mcp-tools needs a list of tool groups" >&2; exit 1; }
      mcp=true; groups="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 1 ;;
  esac
done

tools_of() {
  case "$1" in
    query) echo "run_gremlin_query get_graph_status" ;;
    schema) echo "get_graph_schema refresh_schema_cache" ;;
    docs) echo "search_gremlin_docs get_gremlin_doc_page" ;;
    translate) echo "format_gremlin_query translate_gremlin_query" ;;
    validate) echo "validate_gremlin_query" ;;
    *) return 1 ;;
  esac
}

if [[ -n "${FLUENCY_KIRO_TIMEOUT:-}" && ! "$FLUENCY_KIRO_TIMEOUT" =~ ^[1-9][0-9]*$ ]]; then
  echo "FLUENCY_KIRO_TIMEOUT must be a whole number of seconds: $FLUENCY_KIRO_TIMEOUT" >&2
  exit 1
fi

# the flags the driver sets, and those that would change what the agent can reach
reserved=(--agent --agent-engine --v2 --v3 --model --output-format --format --no-interactive --trust-all-tools
  --trust-tools --require-mcp-startup --resume --resume-id --resume-picker --mode --cloud --repo --tui --legacy-ui)
# shellcheck disable=SC2086
for word in ${FLUENCY_KIRO_ARGS:-}; do
  rejected=false
  for flag in "${reserved[@]}"; do
    [[ "$word" == "$flag" || "$word" == "$flag="* ]] && rejected=true
  done
  [[ "$word" =~ ^-[A-Za-z]+$ && "$word" == *[afr]* ]] && rejected=true
  if [[ "$rejected" == true ]]; then
    echo "FLUENCY_KIRO_ARGS must not set $word; the driver sets the agent, engine, model and output itself" >&2
    exit 1
  fi
done

mcp_version=""
command=""
package=""
selected=()
if [[ "$mcp" == true ]]; then
  : "${FLUENCY_GREMLIN_ENDPOINT:?--mcp needs FLUENCY_GREMLIN_ENDPOINT}"
  package="${GREMLIN_MCP_PACKAGE:-gremlin-mcp}"
  # the runner starts this script in an empty directory, so a relative path would point nowhere
  [[ "$package" == .* ]] && { echo "GREMLIN_MCP_PACKAGE must be an absolute path: $package" >&2; exit 1; }
  if [[ "$package" == /* ]]; then
    [[ -f "$package/dist/server.js" ]] || { echo "no built gremlin-mcp at $package" >&2; exit 1; }
    command="node"
    mcp_version="; gremlin-mcp $(node -p 'require(process.argv[1] + "/package.json").version' "$package") at $package"
  else
    command="npx"
    mcp_version="; gremlin-mcp $package"
  fi

  for group in ${groups//,/ }; do
    tools_of "$group" >/dev/null || { echo "unknown gremlin-mcp tool group: $group" >&2; exit 1; }
  done
  for group in query schema docs translate validate; do
    if [[ ",$groups," == *",$group,"* ]]; then
      for tool in $(tools_of "$group"); do selected+=("$tool"); done
    fi
  done
  [[ ${#selected[@]} -gt 0 ]] || { echo "--mcp-tools selected no tools: $groups" >&2; exit 1; }
  mcp_version+="; tools $groups"
fi

kiro_version=$("$kiro" --version 2>/dev/null < /dev/null) || true
kiro_version="${kiro_version%%$'\n'*}"
kiro_version="${kiro_version#"${kiro_version%%[![:space:]]*}"}"
kiro_version="${kiro_version%"${kiro_version##*[![:space:]]}"}"
[[ -n "$kiro_version" ]] || kiro_version="kiro-cli unknown"

home=$(mktemp -d)
trap 'rm -rf "$home"' EXIT
mkdir -p "$home/settings" "$home/agents" "$home/out"
# no default resources inherited from the user's setup, and no update in the middle of a run
cat > "$home/settings/cli.json" <<JSON
{"chat.disableInheritingDefaultResources": true, "app.disableAutoupdates": true}
JSON
# The agent file is in the v2 format: the v3 engine upgrades it in place on start, and stops if it cannot. Each
# selected tool is listed once by name, never as the bare @gremlin, which would give every tool the server registers,
# and both lists are sorted, the only order the upgrade keeps in both. expected.json, outside agents/, records what
# was written.
FLUENCY_HOME="$home" FLUENCY_MCP="$mcp" FLUENCY_MCP_COMMAND="$command" FLUENCY_MCP_PACKAGE="$package" \
FLUENCY_MCP_ENDPOINT="${FLUENCY_GREMLIN_ENDPOINT:-}" FLUENCY_MCP_GROUPS="$groups" FLUENCY_MCP_SELECTED="${selected[*]}" \
node -e '
  const fs = require("fs");
  const e = process.env;
  const mcpServers = {};
  let names = [];
  if (e.FLUENCY_MCP === "true") {
    const args = e.FLUENCY_MCP_COMMAND === "node" ? [e.FLUENCY_MCP_PACKAGE + "/dist/server.js"] : ["-y", e.FLUENCY_MCP_PACKAGE];
    mcpServers.gremlin = {
      command: e.FLUENCY_MCP_COMMAND,
      args,
      env: { GREMLIN_MCP_ENDPOINT: e.FLUENCY_MCP_ENDPOINT, GREMLIN_MCP_TOOLS: e.FLUENCY_MCP_GROUPS },
    };
    names = e.FLUENCY_MCP_SELECTED.split(" ");
  }
  const tools = names.map((n) => "@gremlin/" + n).sort();
  const agent = {
    name: "fluency",
    description: "gremlin-fluency agent",
    mcpServers,
    tools,
    allowedTools: [...tools],
    resources: [],
    hooks: {},
    includeMcpJson: false,
  };
  fs.writeFileSync(e.FLUENCY_HOME + "/agents/fluency.json", JSON.stringify(agent, null, 2) + "\n");
  const expected = { mcpServers, tools: tools.map((t) => t.slice("@gremlin/".length)) };
  fs.writeFileSync(e.FLUENCY_HOME + "/expected.json", JSON.stringify(expected, null, 2) + "\n");
' < /dev/null

echo "fluency-version: $kiro_version (engine v3)$mcp_version" >&2

mcp_args=(); [[ "$mcp" == true ]] && mcp_args=(--require-mcp-startup)
timeout_cmd=(); [[ -n "${FLUENCY_KIRO_TIMEOUT:-}" ]] && timeout_cmd=(timeout -k 10 "$FLUENCY_KIRO_TIMEOUT")
# stdout goes to a file rather than a pipeline, so kiro-cli's exit status is kept; the prompt is this script's stdin
set +e
# shellcheck disable=SC2086
KIRO_HOME="$home" "${timeout_cmd[@]}" "$kiro" chat --no-interactive --agent-engine v3 --agent fluency \
    --model "$MODEL" --output-format stream-json "${mcp_args[@]}" ${FLUENCY_KIRO_ARGS:-} > "$home/out/stream.jsonl"
st=$?
set -e

exit "$st"
