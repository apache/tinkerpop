<!--

 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.

-->

# Gremlin MCP Server

> **Connect AI agents like Claude, Cursor, and Windsurf to your graph databases!**

An [MCP](https://modelcontextprotocol.io/) (Model Context Protocol) server that enables AI assistants to interact with
any Apache TinkerPop-compatible graph database hosted in [Gremlin Server](https://tinkerpop.apache.org/docs/current/reference/#gremlin-server)
through natural language. Query your data, discover schemas, analyze relationships, and manage graph data using simple
conversations.

## ✨ What You Can Do

Talk to your graph database naturally:

- 🔍 **"What's the structure of my graph?"** - Automatic schema discovery
- 📊 **"Show me all users over 30 and their connections"** - Complex graph queries
- 🔗 **"Find the shortest path between Alice and Bob"** - Relationship analysis
- 📈 **"Give me graph statistics and metrics"** - Data insights
- 🧠 **Smart enum discovery** - AI learns your data's valid values automatically

## 🛠️ Available Tools

Your AI assistant gets access to these powerful tools:

| Tool                           | Purpose          | What It Does                                                        |
| ------------------------------ | ---------------- | ------------------------------------------------------------------- |
| 🔍 **get_graph_status**        | Health Check     | Verify database connectivity and server status                      |
| 📋 **get_graph_schema**        | Schema Discovery | Get complete graph structure with vertices and edges                |
| ⚡ **run_gremlin_query**       | Query Execution  | Execute any Gremlin traversal query with full syntax support        |
| 🔄 **refresh_schema_cache**    | Cache Management | Force immediate refresh of cached schema information                |
| 🔄 **translate_gremlin_query** | Translation      | Translate a Gremlin query to a target language variant              |
| 👌 **format_gremlin_query**    | Query Formatting | Format a Gremlin query string using gremlint                        |
| ✅ **validate_gremlin_query**  | Query Validation | Check a query's syntax, labels and property keys without running it |
| 📚 **search_gremlin_docs**     | Documentation    | Search the TinkerPop docs for a given TinkerPop version             |
| 📄 **get_gremlin_doc_page**    | Documentation    | Read one page of those docs as Markdown                             |

### Gremlin Query Translation

The `translate_gremlin_query` tool translates a Gremlin query to a target language variant. Supported targets
are: `canonical`, `javascript`, `python`, `go`, `dotnet`, `java`, `groovy`, and `anonymized`.

The optional `source` parameter describes the dialect of the input. When omitted or set to `auto` (the default),
the server first applies mechanical normalization and then requests LLM normalization from the MCP client via MCP
sampling before translating. If the MCP client does not support sampling, the LLM step is skipped and a warning
is included in the response. Set `source` to `canonical` to skip normalization entirely when the input is already
in canonical gremlin-language ANTLR format.

### Query Validation

`validate_gremlin_query` checks a Gremlin query without running it. It parses the query with the Gremlin grammar and
reports syntax errors with their line and column. It then checks the vertex labels, edge labels and property keys the
query names against the graph schema, and suggests near matches for names the schema does not have. Labels are
checked against the full label list, which schema discovery reads with a full scan. A property key is checked against
the keys of every label, whatever label the query is on, so the tool reports a key the graph does not have at all,
not a key used on the wrong label. Keys are found on a sample of up to 100 elements per label, so a key missing from
the sample is reported as unverified rather than wrong, together with a read-only query that confirms whether the
key exists. A key missing from the sample is reported as a problem only when the schema includes per-label counts
(`GREMLIN_MCP_SCHEMA_INCLUDE_COUNTS=true`; the default is `false`) and they show the sample covered every element of
every label. Only names in positions that always hold a label or a property key are checked, such as `out('knows')`
or `hasKey('name')`. Names that may refer to something else, such as a key in `by('name')` or `select('name')`, which
could name a map key from an earlier step, and meta-property keys are not checked. Values are not checked either. A
name that is in a checked position but cannot be read, such as a variable, is listed as unverified with the reason. A
query that holds more than one traversal is unverified too, since a server may return
the result of the last one only.

The `result` field takes one of three values:

- `problems_found`: the query has a syntax error or names a label or key the schema proves wrong.
- `unverified`: no problem was found, but something could not be checked, as the `unverified` list says.
- `no_problems_found`: the syntax and every label and key were checked and nothing is unverified.

The `checks` field reports each check on its own: `syntax` (`passed` or `failed`), `labels_and_keys` (`passed`,
`failed`, `partly_verified`, `unverified` or `none_used`). The `summary` field restates the result as one line per finding, each ending with what to do next.

When the syntax is valid, `read_only` says whether every step of the query only reads: `yes`, `no` or `unknown`. A
query with a step that writes, such as `addV()`, `property()`, `drop()` or `mergeV()`, is `no`, and
`known_mutating_steps` lists those steps. `call()` and strategy configuration (`withStrategies()`,
`withoutStrategies()`) give `unknown`, as do transactions and the OLAP steps such as `pageRank()`; these are listed in
`steps_with_unknown_effects` and as an unverified entry, so such a query is never `no_problems_found`. These fields
describe the steps under TinkerPop's semantics, not what a provider's implementation of them does.

The tool uses the same cached schema as `get_graph_schema`, which is kept for 5 minutes. When the cache is cold, the
first check costs one schema generation. If the graph changed since the schema was cached, call
`refresh_schema_cache` before validating.

### TinkerPop Documentation

`search_gremlin_docs` and `get_gremlin_doc_page` serve the reference documentation and the Gremlin Semantics
section of the provider documentation, so the assistant can check step syntax and behavior while it writes Gremlin.
For large pages, search results also name the best-matching section (`page#anchor`), which `get_gremlin_doc_page`
returns on its own.
Both tools require a `version`, chosen from the versions listed in their input schema. There is no default, and the
assistant is told to ask you for your graph's TinkerPop version when it does not know it.

Each gremlin-mcp release includes the docs for its own TinkerPop version. Add docs for other versions (3.7.7, 3.8.2
and later) from the TinkerPop website:

```bash
npx gremlin-mcp docs install 3.8.2
npx gremlin-mcp docs list
```

Installed docs are written to `~/.gremlin-mcp/docs/<version>/`. **Restart gremlin-mcp after installing** so the new
version is offered to the assistant. For a host without internet access, install on another machine and copy
`~/.gremlin-mcp/docs/` to the same location on that host.

### Offline Mode

`GREMLIN_MCP_ENDPOINT` is optional. When not set, graph tools (`get_graph_status`, `get_graph_schema`,
`run_gremlin_query`, `refresh_schema_cache`) are not registered, but `translate_gremlin_query`,
`format_gremlin_query`, `validate_gremlin_query` and the documentation tools remain fully available.
`validate_gremlin_query` then checks syntax only.

### How agents are guided

The server sends MCP server instructions that describe one workflow for writing Gremlin: read the graph's schema with
`get_graph_schema`, write a draft that uses only labels and property keys the graph has, check the draft with
`validate_gremlin_query` and fix what it reports, and test-run a draft with `run_gremlin_query` only when its check
returned `no_problems_found` with `read_only` as "yes". The instructions tell the agent never to write closures or
lambdas and, when it thinks it needs one, to search the docs with `search_gremlin_docs` for a step that does the job,
since newer steps such as `concat()`, `substring()` and `dateDiff()` are often unknown to it. The instructions also
tell the agent never to run a query that writes data just to test it. When `GREMLIN_MCP_TOOLS`
selects fewer tool groups, or no endpoint is set, the steps of the tools that are not registered are left out.
MCP clients differ in whether they show the model the server instructions or the tool descriptions first, so each
tool description also says when to use its tool.

## 🚀 Quick Setup

### Step 1: Install

```bash
# The npx command will automatically install the package if needed
# No separate installation step required
```

#### Alternative: Build from Source

```bash
# Clone and setup
git clone https://github.com/apache/tinkerpop.git
cd tinkerpop/gremlin-js/gremlin-mcp
npm install
npm run build
```

### Step 2: Configure Your AI Client

Add this to your MCP client configuration:

#### Claude Desktop / Cursor / Windsurf

**Using the published package (recommended):**

```json
{
  "mcpServers": {
    "gremlin": {
      "command": "npx",
      "args": ["gremlin-mcp"],
      "env": {
        "GREMLIN_MCP_ENDPOINT": "localhost:8182",
        "GREMLIN_MCP_LOG_LEVEL": "info"
      }
    }
  }
}
```

**From source:**

```json
{
  "mcpServers": {
    "gremlin": {
      "command": "node",
      "args": ["/path/to/gremlin-mcp/dist/server.js"],
      "env": {
        "GREMLIN_MCP_ENDPOINT": "localhost:8182",
        "GREMLIN_MCP_LOG_LEVEL": "info"
      }
    }
  }
}
```

#### With Authentication and GraphTraversalSource

```json
{
  "mcpServers": {
    "gremlin": {
      "command": "npx",
      "args": ["gremlin-mcp"],
      "env": {
        "GREMLIN_MCP_ENDPOINT": "your-server.com:8182/g",
        "GREMLIN_MCP_USERNAME": "your-username",
        "GREMLIN_MCP_PASSWORD": "your-password",
        "GREMLIN_MCP_USE_SSL": "true"
      }
    }
  }
}
```

### Step 3: Start Your Gremlin Server

Make sure your Gremlin-compatible database is running:

```bash
# For Apache TinkerPop Gremlin Server
./bin/gremlin-server.sh start

# Or using Docker
docker run -p 8182:8182 tinkerpop/gremlin-server
```

### Step 4: Test the Connection

Restart your AI client and try asking:

> "Can you check if my graph database is connected and show me its schema?"

## 💡 Usage Examples

### Schema Exploration

**You ask:** _"What's the structure of my graph database?"_

**AI response:** The AI calls `get_graph_schema` and tells you about your vertex types, edge types, and how they're connected.

### Data Analysis

**You ask:** _"Show me all people over 30 and their relationships"_

**AI response:** The AI executes `g.V().hasLabel('person').has('age', gt(30)).out().path()` and explains the results in natural language.

### Graph Metrics

**You ask:** _"Give me some statistics about my graph"_

**AI response:** The AI runs multiple queries to count vertices, edges, and analyze the distribution, then presents a summary.

## 🧠 Automatic Enum Discovery

> **Why this matters:** AI agents work best when they know the exact valid values for properties. Instead of guessing or making invalid queries, they can use precise, real values from your data.

One of the most powerful features of this MCP server is **Automatic Enum Discovery** - it intelligently analyzes your graph data to discover valid property values and provides them as enums to AI agents.

### Query Formatting

**You ask:** _"Format this Gremlin query \`g.V().out('both').project('name','age').by('name').by('age')\`."_

**AI response:** The AI calls the `format_gremlin_query` tool and returns the formatted Gremlin string in `formattedQuery`. Gremlint does not validate the input as Gremlin, so a structured `error` is returned only if Gremlint itself fails. Optional formatting options include `indentation`, `maxLineLength`, and `shouldPlaceDotsAfterLineBreaks`.

### 🤔 The Problem It Solves

**Without Enum Discovery:**

```
AI: "I see this vertex has a 'status' property of type 'string'...
     Let me try querying with status='active'"
Result: ❌ No results (actual values are 'CONFIRMED', 'PENDING', 'CANCELLED')
```

**With Enum Discovery:**

```
AI: "I can see the 'status' property has these exact values:
     ['CONFIRMED', 'PENDING', 'CANCELLED', 'WAITLISTED']
     Let me query with status='CONFIRMED'"
Result: ✅ Perfect results using real data values
```

### 💡 How It Works

The server automatically scans your graph properties and:

1. **Identifies Low-Cardinality Properties** - Properties with a reasonable number of distinct values
2. **Extracts Real Values** - Samples actual data from your graph
3. **Provides as Enums** - Includes valid values in the schema for AI agents

**Example Output:**

```json
{
  "name": "bookingStatus",
  "type": ["string"],
  "cardinality": "single",
  "enum": ["CONFIRMED", "PENDING", "CANCELLED", "WAITLISTED"],
  "sample_values": ["CONFIRMED", "PENDING"]
}
```

### 🎯 Benefits for AI Agents

- **🎯 Accurate Queries** - AI uses real values instead of guessing
- **⚡ Faster Results** - No trial-and-error with invalid values
- **🧠 Better Understanding** - AI learns your data vocabulary
- **📊 Smarter Analytics** - Enables grouping and filtering with actual categories

### ⚙️ Configuration Options

Fine-tune enum discovery to match your data:

```bash
# Enable/disable enum discovery
GREMLIN_MCP_ENUM_DISCOVERY_ENABLED="true"         # Default: true

# Control what gets detected as enum
GREMLIN_MCP_ENUM_CARDINALITY_THRESHOLD="10"       # Max distinct values for enum (default: 10)

# Exclude specific properties
GREMLIN_MCP_ENUM_PROPERTY_DENYLIST="id,uuid,timestamp,createdAt,updatedAt"

# Schema optimization
GREMLIN_MCP_SCHEMA_MAX_ENUM_VALUES="10"           # Limit enum values shown (default: 10)
GREMLIN_MCP_SCHEMA_INCLUDE_SAMPLE_VALUES="false"  # Reduce schema size (default: false)
```

### 🚫 Property Denylist

Some properties should never be treated as enums:

**Automatically Excluded:**

- **High-cardinality** properties (> threshold unique values)
- **Numeric IDs** and **UUIDs**
- **Timestamps** and **dates**
- **Long text** fields

**Manual Exclusion:**

```bash
# Exclude specific properties by name
GREMLIN_MCP_ENUM_PROPERTY_DENYLIST="userId,sessionId,description,notes,content"
```

**Common Denylist Patterns:**

- `id,uuid,guid` - Unique identifiers
- `timestamp,createdAt,updatedAt,lastModified` - Time fields
- `description,notes,comment,content,text` - Free text fields
- `email,url,phone,address` - Personal/contact data
- `hash,token,key,secret` - Security-related fields

### 🛠️ Real-World Examples

**E-commerce Graph:**

```json
{
  "orderStatus": {
    "enum": ["PENDING", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]
  },
  "productCategory": {
    "enum": ["ELECTRONICS", "CLOTHING", "BOOKS", "HOME", "SPORTS"]
  },
  "paymentMethod": {
    "enum": ["CREDIT_CARD", "PAYPAL", "BANK_TRANSFER", "CRYPTO"]
  }
}
```

**Social Network Graph:**

```json
{
  "relationshipType": {
    "enum": ["FRIEND", "FAMILY", "COLLEAGUE", "ACQUAINTANCE"]
  },
  "privacyLevel": {
    "enum": ["PUBLIC", "FRIENDS", "PRIVATE"]
  },
  "accountStatus": {
    "enum": ["ACTIVE", "SUSPENDED", "DEACTIVATED"]
  }
}
```

### 🔧 Tuning for Your Data

**For Large Datasets:**

```bash
GREMLIN_MCP_ENUM_CARDINALITY_THRESHOLD="5"     # Stricter enum detection
GREMLIN_MCP_SCHEMA_MAX_ENUM_VALUES="5"         # Fewer values in schema
```

**For Rich Categorical Data:**

```bash
GREMLIN_MCP_ENUM_CARDINALITY_THRESHOLD="25"    # More permissive detection
GREMLIN_MCP_SCHEMA_MAX_ENUM_VALUES="20"        # Show more enum values
```

**For Performance-Critical Environments:**

```bash
GREMLIN_MCP_ENUM_DISCOVERY_ENABLED="false"     # Disable for faster schema loading
GREMLIN_MCP_SCHEMA_INCLUDE_SAMPLE_VALUES="false" # Minimal schema size
```

This intelligent enum discovery transforms how AI agents interact with your graph data, making queries more accurate and insights more meaningful! 🎯

## ⚙️ Configuration Options

### Basic Configuration

```bash
# Optional - when not set, graph tools are unavailable but translate and format tools remain active
GREMLIN_MCP_ENDPOINT="localhost:8182"

# Optional
GREMLIN_MCP_USE_SSL="true"              # Enable SSL/TLS
GREMLIN_MCP_USERNAME="username"         # Authentication
GREMLIN_MCP_PASSWORD="password"         # Authentication
GREMLIN_MCP_IDLE_TIMEOUT="300"          # Connection timeout in seconds (default: 300)
GREMLIN_MCP_LOG_LEVEL="info"                    # Logging level: error, warn, info, debug
GREMLIN_MCP_TOOLS="query,schema,docs,translate,validate"   # Tool groups to register (default: all)
```

`GREMLIN_MCP_TOOLS` is a comma-separated list of the tool groups to register: `query` (`run_gremlin_query`,
`get_graph_status`), `schema` (`get_graph_schema`, `refresh_schema_cache`), `docs` (`search_gremlin_docs`,
`get_gremlin_doc_page`), `translate` (`format_gremlin_query`, `translate_gremlin_query`) and `validate`
(`validate_gremlin_query`). When it is not set, all groups are registered. An unknown group name stops the server at
startup. The `query` and `schema` tools still need `GREMLIN_MCP_ENDPOINT`.

### Advanced Configuration

```bash
# Schema and performance tuning
GREMLIN_MCP_ENUM_DISCOVERY_ENABLED="true"         # Enable smart enum detection (default: true)
GREMLIN_MCP_ENUM_CARDINALITY_THRESHOLD="10"       # Max distinct values for enum detection (default: 10)
GREMLIN_MCP_ENUM_PROPERTY_DENYLIST="id,timestamp" # Exclude specific properties from enum detection
GREMLIN_MCP_SCHEMA_INCLUDE_SAMPLE_VALUES="false"  # Include sample values in schema (default: false)
GREMLIN_MCP_SCHEMA_MAX_ENUM_VALUES="10"           # Limit enum values shown (default: 10)
GREMLIN_MCP_SCHEMA_INCLUDE_COUNTS="false"         # Include vertex/edge counts in schema (default: false)
```

## 🔐 Security Considerations

> **⚠️ Important:** This server is designed for development and trusted environments.

### Current Limitations

- Basic input sanitization (advanced injection protection in development)
- No connection pooling or rate limiting
- All Gremlin syntax is permitted
- No audit logging for security monitoring

### Recommended Security Practices

- 🔒 Use behind a firewall in production
- 🔑 Enable strong authentication on Gremlin Server
- 📊 Monitor query patterns and resource usage
- 👓 Consider using a read-only graph configuration if you do not expect or desire mutations
- 🛡️ Consider a query proxy for additional security controls
- 🔄 Keep dependencies updated

## 🆘 Troubleshooting

### Connection Issues

| Problem                 | Solution                                                        |
| ----------------------- | --------------------------------------------------------------- |
| "Connection refused"    | Verify Gremlin server is running: `curl http://localhost:8182/` |
| "Authentication failed" | Check `GREMLIN_MCP_USERNAME` and `GREMLIN_MCP_PASSWORD`         |
| "Invalid endpoint"      | Use format `host:port` or `host:port/g` for traversal source    |

### Common Error Messages

- **"Schema cache failed"** - Server couldn't discover graph structure (empty database?)
- **"Invalid query syntax"** - Gremlin query has syntax errors
- **"Timeout"** - Query took too long, check `GREMLIN_MCP_IDLE_TIMEOUT`

### Testing Your Setup

```bash
# Test connection
curl -f http://localhost:8182/

# Check server logs
tail -f logs/gremlin-mcp.log

# Verify schema endpoint
curl http://localhost:8182/gremlin
```

---

## 🔧 Developer Documentation

_The following sections are for developers who want to contribute to or modify the server._

### Development Setup

```bash
# Clone and install
git clone https://github.com/apache/tinkerpop.git
cd tinkerpop/gremlin-js/gremlin-mcp
npm install

# Development with hot reload
npm run dev

# Run tests
npm test
npm run test:coverage
npm run test:watch

# Integration tests (requires running Gremlin server)
GREMLIN_MCP_ENDPOINT=localhost:8182/g npm run test:it

# All tests together (unit + integration)
npm test && npm run test:it
```

### Architecture

- **Full Type Safety**: TypeScript + Effect functional programming patterns
- **Effect-based Architecture**: Uses Effect.ts for composable, type-safe operations
- **Service-Oriented Design**: Dependencies managed through Effect's Context.Tag patterns
- **Layer-Based Composition**: Application built using Effect.Layer for dependency resolution
- **Comprehensive Testing**: Unit + Integration tests with Effect testing patterns
- **Error Handling**: Effect-based error management with custom error types

### Project Structure

```
src/
├── server.ts              # Effect-based MCP server with graceful startup/shutdown
├── config.ts              # Effect.Config-based configuration validation
├── constants.ts           # Application constants integrated with Effect configuration
├── gremlin/
│   ├── service.ts         # GremlinService using Effect.Context.Tag pattern
│   ├── schema-service.ts  # SchemaService with Effect dependency injection
│   └── types.ts           # TypeScript types and schemas
├── handlers/              # Effect-based MCP request handlers
│   ├── tools.ts           # Effect-based tool handlers
│   ├── resources.ts       # Effect-based resource handlers
│   └── effect-runtime-bridge.ts # ManagedRuntime container for Effect execution
└── utils/                 # Effect-based utility modules
    ├── result-parser.ts   # Gremlin result parsing with metadata extraction
    └── type-guards.ts     # Runtime type checking functions
```

### Available Scripts

| Command            | Purpose                                         |
| ------------------ | ----------------------------------------------- |
| `npm run build`    | Compile TypeScript to JavaScript                |
| `npm run dev`      | Development mode with hot reload                |
| `npm test`         | Run unit test suite                             |
| `npm run lint`     | Code linting with ESLint                        |
| `npm run format`   | Code formatting with Prettier                   |
| `npm run validate` | Run all checks (format, lint, type-check, test) |

### Smart Schema Discovery

The server implements intelligent schema discovery with enumeration detection:

```json
{
  "name": "status",
  "type": ["string"],
  "cardinality": "single",
  "enum": ["Confirmed", "Pending", "Cancelled", "Waitlisted"]
}
```

### Contributing

Follow the Apache TinkerPop [contribution guidelines](https://github.com/apache/tinkerpop/blob/master/CONTRIBUTING.asciidoc)

### Testing Strategy

- **Unit Tests** (`tests/`): Individual component testing
  - Component isolation with comprehensive mocking
  - Type safety validation with Zod schemas
  - Fast execution without external dependencies
- **Integration Tests** (`tests/integration/`): Full workflow testing
  - Real Gremlin server connections via Docker
  - End-to-end MCP protocol validation
  - Database operations and query execution
- **CI Testing**: Automated testing in GitHub Actions
  - Unit tests run on every commit
  - Integration tests run with Docker Gremlin server
  - Both required for releases

## License

This project is licensed under the Apache License 2.0 - see the [LICENSE](https://www.apache.org/licenses/LICENSE-2.0)
file for details.

This project is part of the [Apache TinkerPop](https://tinkerpop.apache.org/) project.

---
