# Connect an AI client to `runnel-mcp`: recipes

This page gives one recipe each for four clients: Claude Code, Codex CLI, Antigravity and OpenCode. Each starts `runnel-mcp` as a stdio server, in the read-only mode it has by default, and shows the extra flags for a session that may write. The server, its tools and its guard are described in [MCP server](mcp.md); read [The guard](mcp.md#the-guard) before you start a server with `--allow-effects`.

> **None of these recipes has been run with its client.** Each was written from the `runnel-mcp` documents and from the configuration format the client documents, and it is marked *not yet run with the client*. Under each recipe two lines, *Client version* and *Date tested*, stay empty until a person has run the recipe and filled them in. The shape of a client's configuration file can change between versions of the client: if a snippet is refused, trust the client's own documentation and keep the arguments after the command.

## What every recipe shares

All four recipes start the same program with the same arguments. Only the file or the command that tells the client about it differs.

| Part | Value in the recipes | Meaning |
|---|---|---|
| Command | `/opt/runnel/runnel-mcp` | The absolute path of the `runnel-mcp` executable. Install `runnel` and any companion from the same release beside it; the server finds them there and never searches `PATH` ([Build and install](mcp.md#build-and-install)). |
| `--workdir` | `/srv/runnel/work` | Required. Every path a tool receives, and every document a pipeline links, must be inside it. Use a directory made for the session, not your home directory. |

A server started with only these two arguments is read-only: it lists only the read class of tools, and a call by name to any other tool is refused with `RNL-MCP-EFFECTS-DISABLED`. There is no second switch ([Read-only mode](mcp.md#the-guard)).

### Flags for effects

To let a session create a Pipeline, add a stage, run, or reset state, add these arguments after `--workdir`. Each is explained in [Start-up options](mcp.md#start-up-options).

| Argument | In the recipes | Notes |
|---|---|---|
| `--allow-effects` | no value | Offers the tools with effects. The server refuses to start without `--audit-log` (`RNL-MCP-AUDIT-LOG-REQUIRED`). |
| `--audit-log FILE` | `/var/log/runnel-mcp/audit.jsonl` | One JSON line per tool call, refused calls included. Give an absolute path in a directory only the operator can change. A file inside `--workdir`, or inside a path an allow-list names, is refused at start-up (`RNL-MCP-AUDIT-LOG-EXPOSED`). |
| `--allow-pipeline PATH` | `pipelines/orders.yaml` | A tool may load only this Pipeline document. A path from `--workdir`. Repeatable. Without one, any Pipeline inside `--workdir`. |
| `--allow-destination-location TEXT` | `example-bucket/orders` | A tool may use only a destination at this place: a bucket, a directory, or `host/schema` for a database. Repeatable. Without one, any destination. |
| `--max-destructive-calls N` | not set | The calls of tools that delete or reset that one process allows. Default 10. |

Set both allow-lists whenever you set `--allow-effects`: without them any Pipeline inside `--workdir` and any destination its documents name is allowed. A tool that deletes or resets also asks for a typed `confirm` value; see [Typed confirmation](mcp.md#the-guard).

### Credentials and the environment

`runnel-mcp` hands its child commands a closed environment: only the variables you name with `--secret-env NAME` (a secret, masked in everything the server sends) and `--pass-env NAME` (no secret), plus a short fixed list ([A closed environment](mcp.md#safety)). A variable can reach the server only if the client starts the server with it. Whether and how a client forwards a variable from your shell to a stdio server is **not verified for any of the four clients**: test it with a harmless variable and `--pass-env` before you rely on it, and read the warning on [`--secret-env`](mcp.md#start-up-options) first. Do not write a secret value into a client's configuration file or a command line that a shell history keeps; pass credentials scoped to the API under test only.

### Checks to run in each client

After you register the server, check these in order, and write what you saw under *Client version* and *Date tested*:

1. The client starts one `runnel-mcp` process (`ps` shows it) and shows its tools.
2. A read-only server shows no `run`, `pipeline_create`, `state_reset` or `destination_check` tool. Ask the client to list its tools, or read `tools/list`.
3. An offline tool works: ask for `help`, or for `explain` of a diagnostic code. Neither needs a network.
4. The resources (`runnel://schemas/...`, `runnel://docs/...`) and the prompt `create_connector` are listed. A client may show tools and not prompts or resources: check each on its own.
5. Closing the client ends the process, and the exit code is `0`.
6. No secret appears in a tool result, in the client's log or in the start-up line on standard error.
7. The client's per-call timeout. The server stops a tool after 15 minutes ([One child at a time](mcp.md#safety)); a client may give up sooner.

If the client does not show the prompt `create_connector`, follow the [authoring guide](connector-from-documentation.md) by hand: read it through the resource `runnel://docs/operations/connector-from-documentation.md`, or from the file, and call the tools yourself in the order the guide gives. The recipe works with tools alone.

## Claude Code

*Not yet run with the client.*

- Client version: ______ (fill in after the test)
- Date tested: ______ (fill in after the test)

Read-only, registered from a shell. The options come before the name, and `--` ends them:

```sh
claude mcp add --transport stdio runnel -- \
  /opt/runnel/runnel-mcp --workdir /srv/runnel/work
```

The same server written by hand in a `.mcp.json` file, the file a project scope uses:

```json
{
  "mcpServers": {
    "runnel": {
      "type": "stdio",
      "command": "/opt/runnel/runnel-mcp",
      "args": ["--workdir", "/srv/runnel/work"]
    }
  }
}
```

A path that is only valid on your machine does not belong in a file you commit. Without `--scope`, the command registers the server for you alone, in the project you ran it from.

With effects, remove the read-only entry first (`claude mcp remove runnel`), or give this one another name, so the two never run at once:

```sh
claude mcp add --transport stdio runnel -- \
  /opt/runnel/runnel-mcp --workdir /srv/runnel/work \
  --allow-effects --audit-log /var/log/runnel-mcp/audit.jsonl \
  --allow-pipeline pipelines/orders.yaml \
  --allow-destination-location example-bucket/orders
```

Check with `claude mcp list`, and `/mcp` inside a session. A server prompt appears in Claude Code as a slash command; with the server registered as `runnel`, `/mcp__runnel__create_connector` ([Prompts](mcp.md#prompts)). Check that the command is offered and that an invocation with a `name` starts the work.

## Codex CLI

*Not yet run with the client.*

- Client version: ______ (fill in after the test)
- Date tested: ______ (fill in after the test)

Read-only, registered from a shell:

```sh
codex mcp add runnel -- /opt/runnel/runnel-mcp --workdir /srv/runnel/work
```

The same server written by hand in `~/.codex/config.toml`. `tool_timeout_sec` is the client's per-call limit in seconds; the server's own deadline is 15 minutes (900 seconds). The value is a suggestion, not a measured need:

```toml
[mcp_servers.runnel]
command = "/opt/runnel/runnel-mcp"
args = ["--workdir", "/srv/runnel/work"]
tool_timeout_sec = 900
```

With effects, the same table with more arguments:

```toml
[mcp_servers.runnel]
command = "/opt/runnel/runnel-mcp"
args = [
  "--workdir", "/srv/runnel/work",
  "--allow-effects",
  "--audit-log", "/var/log/runnel-mcp/audit.jsonl",
  "--allow-pipeline", "pipelines/orders.yaml",
  "--allow-destination-location", "example-bucket/orders",
]
tool_timeout_sec = 900
```

Check that a refused call comes back as a structured diagnostic (a code such as `RNL-MCP-EFFECTS-DISABLED` in the result) and not as a client error, and what the client does when a tool takes longer than `tool_timeout_sec`.

## Antigravity

*Not yet run with the client.*

- Client version: ______ (fill in after the test)
- Date tested: ______ (fill in after the test)

The IDE reads its servers from a file named `mcp_config.json`, which the IDE opens from its MCP server management view as the raw configuration. Merge the entry below into its `mcpServers` map and let the IDE discover the server again. Read-only:

```json
{
  "mcpServers": {
    "runnel": {
      "command": "/opt/runnel/runnel-mcp",
      "args": ["--workdir", "/srv/runnel/work"]
    }
  }
}
```

With effects:

```json
{
  "mcpServers": {
    "runnel": {
      "command": "/opt/runnel/runnel-mcp",
      "args": [
        "--workdir", "/srv/runnel/work",
        "--allow-effects",
        "--audit-log", "/var/log/runnel-mcp/audit.jsonl",
        "--allow-pipeline", "pipelines/orders.yaml",
        "--allow-destination-location", "example-bucket/orders"
      ]
    }
  }
}
```

Check that the IDE rediscovers the server after a change and that it shows a schema resource. The command line client of Antigravity has its own `agy mcp` management, which this recipe does not describe: test it separately and record it as a second line of *Client version* and *Date tested*.

## OpenCode

*Not yet run with the client.*

- Client version: ______ (fill in after the test; record the major version)
- Date tested: ______ (fill in after the test)

The layout of the `mcp` key differs between major versions of OpenCode, and this page does not know which one you have. The recipe follows the layout of the documentation of the second major version, in `opencode.jsonc`: a server with `"type": "local"` and its command as one list that holds the executable first and the arguments after it. Read-only:

```jsonc
{
  "mcp": {
    "servers": {
      "runnel": {
        "type": "local",
        "command": ["/opt/runnel/runnel-mcp", "--workdir", "/srv/runnel/work"]
      }
    }
  }
}
```

With effects:

```jsonc
{
  "mcp": {
    "servers": {
      "runnel": {
        "type": "local",
        "command": [
          "/opt/runnel/runnel-mcp",
          "--workdir", "/srv/runnel/work",
          "--allow-effects",
          "--audit-log", "/var/log/runnel-mcp/audit.jsonl",
          "--allow-pipeline", "pipelines/orders.yaml",
          "--allow-destination-location", "example-bucket/orders"
        ]
      }
    }
  }
}
```

If the client reports that it cannot negotiate the protocol with the server, the server answers the revision a client asks for from `2025-11-25`, `2025-06-18`, `2025-03-26` and `2024-11-05` ([Protocol](mcp.md#protocol)). Check what the client does by default and whether its server entry has a protocol setting, then record the setting in the test lines above. If the snippet is refused, look up the `mcp` layout of the installed version in the OpenCode documentation: only the shape of the entry changes, not the command or its arguments.

## What these recipes do not cover

- Clients not listed. Any client that starts a stdio server from a command and arguments can use the arguments above.
- A remote server. `runnel-mcp` has only the stdio transport ([Limits of this version](mcp.md#limits-of-this-version)).
- Whether a client forwards environment variables, shows prompts or resources, or shortens a call. Each is a line of the checklist above, to be filled in after a real test.
