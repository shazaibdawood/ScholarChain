# MCP setup preparation

This command document records the human-controlled setup for the four read-only MCP registrations in the root `.mcp.json`. The JSON uses the canonical `mcpServers` object and stdio declarations. It is a prepared client manifest; the current Codex session consumes its own `config.toml` and does not infer activation from this file.

## State of each integration

| Registration | Configured | Connected | Permission verified | Availability | Human prerequisite |
|---|---|---|---|---|---|
| `github-inspection` | Yes, in `.mcp.json` | Pending | Pending | Unverified | Docker and a narrowly scoped GitHub token in `GITHUB_PERSONAL_ACCESS_TOKEN`; the server is forced to `repos,issues,pull_requests` and `--read-only`. |
| `aws-inspection` | Yes, in `.mcp.json` | Pending | Pending | Unverified | `uvx`, Python/uv runtime support, and read-only IAM credentials supplied through `AWS_PROFILE`/`AWS_REGION` or the AWS credential chain. `READ_OPERATIONS_ONLY=true` is an API filter; IAM remains the boundary. |
| `terraform-inspection` | Yes, in `.mcp.json` | Pending | Pending | Unverified | Docker and the pinned `hashicorp/terraform-mcp-server:1.2.0` image. Public Registry inspection needs no HCP token. `ENABLE_TF_OPERATIONS=false` remains explicit. |
| `aws-documentation` | Yes, in `.mcp.json` | Pending | Pending | Unverified | `uvx` with Python 3.10+ support. Public AWS documentation needs no AWS credentials. |

No server was launched, downloaded, authenticated, connected, inventoried, or called during this preparation. No credential value is stored here. The values in `.mcp.json` are environment references or non-secret controls only.

## Safe activation checkpoint

Activation is a human action after constitutional ratification and a fresh session. The human must first verify Docker/uv availability, image/package provenance, and credential scope. Then copy the reviewed declarations into the approved native Codex configuration, leaving every server disabled until the fresh-session probe is authorized. Do not add AWS mutation tools, Terraform operations, GitHub write tools, remote connectors, or broad credentials.

The following is a fenced preparation snippet only. Its declarations are reused by the inactive `.codex/config.toml` candidate; `enabled = false` is intentional during preparation. The official Codex configuration reference documents `command`, `env`, `env_vars`, `enabled`, and `enabled_tools` for `mcp_servers.<id>` (https://learn.chatgpt.com/docs/config-file/config-reference). Codex `env_vars` whitelists inherited local variables; it does not use `${VAR}` interpolation. The `.mcp.json` file remains compatible with Claude Code's documented `${VAR}` expansion (https://docs.anthropic.com/en/docs/claude-code/mcp), so the two snippets deliberately use different environment forms.

```toml
[mcp_servers.github-inspection]
command = "docker"
args = ["run", "-i", "--rm", "-e", "GITHUB_PERSONAL_ACCESS_TOKEN", "ghcr.io/github/github-mcp-server", "stdio", "--toolsets=repos,issues,pull_requests", "--read-only"]
env_vars = ["GITHUB_PERSONAL_ACCESS_TOKEN"]
enabled = false
enabled_tools = ["get_file_contents", "list_issues", "issue_read", "list_pull_requests", "pull_request_read", "list_commits"]

[mcp_servers.aws-inspection]
command = "uvx"
args = ["awslabs.aws-api-mcp-server@latest"]
env = { READ_OPERATIONS_ONLY = "true" }
env_vars = ["AWS_PROFILE", "AWS_REGION"]
enabled = false
enabled_tools = ["call_aws"]

[mcp_servers.terraform-inspection]
command = "docker"
args = ["run", "-i", "--rm", "-e", "ENABLE_TF_OPERATIONS=false", "hashicorp/terraform-mcp-server:1.2.0", "stdio", "--tools=search_provider_docs,get_provider_details,get_latest_provider_version,get_provider_capabilities,search_modules,get_module_details,get_latest_module_version,search_policies,get_policy_details"]
enabled = false
enabled_tools = ["search_provider_docs", "get_provider_details", "get_latest_provider_version", "get_provider_capabilities", "search_modules", "get_module_details", "get_latest_module_version", "search_policies", "get_policy_details"]

[mcp_servers.aws-documentation]
command = "uvx"
args = ["awslabs.aws-documentation-mcp-server@latest"]
env = { AWS_DOCUMENTATION_PARTITION = "aws", FASTMCP_LOG_LEVEL = "ERROR" }
enabled = false
enabled_tools = ["read_documentation", "search_documentation", "read_sections", "search_table", "recommend"]
```

After approval, the human should enable one server at a time in a fresh session, confirm the advertised tool set, and record each result separately as configured, connected, permission-verified, or unavailable. A failed startup or missing executable is an availability result, not evidence of a successful connection. No cloud write or destructive probe is permitted.

## Preserved provider evidence

The prior documentation-only integration notes are preserved here so the manifest can remain an interoperable JSON file:

- GitHub: official local configuration documents `--toolsets`, `--tools`, `--exclude-tools`, and `--read-only`; the official image is `ghcr.io/github/github-mcp-server`. Source: https://github.com/github/github-mcp-server/blob/main/docs/server-configuration.md
- AWS API: the official `awslabs.aws-api-mcp-server` package supports `uvx`, `READ_OPERATIONS_ONLY=true`, `AWS_REGION`, and AWS credential environment variables. Read-only API filtering does not replace IAM. Source: https://github.com/awslabs/mcp/blob/main/src/aws-api-mcp-server/README.md
- Terraform: the official `hashicorp/terraform-mcp-server` supports stdio, individual `--tools` allowlists, and `ENABLE_TF_OPERATIONS=false`; the registry tool names are listed in its official tool registry. Sources: https://github.com/hashicorp/terraform-mcp-server and https://raw.githubusercontent.com/hashicorp/terraform-mcp-server/main/pkg/toolsets/registry.go
- AWS documentation: the official AWS Labs package supports stdio through `uvx`, `AWS_DOCUMENTATION_PARTITION=aws`, and `FASTMCP_LOG_LEVEL`; public documentation requires no AWS credentials. Source: https://github.com/awslabs/mcp/blob/main/src/aws-documentation-mcp-server/README.md

## Validation and boundaries

Offline validation performed for this preparation: parse `.mcp.json` with a real JSON parser; parse the fenced TOML with a real TOML parser; confirm the top-level object is `mcpServers`; confirm all four registrations have stdio `command`/`args`; confirm the Docker GitHub token is forwarded with `-e GITHUB_PERSONAL_ACCESS_TOKEN`; confirm no `integrations` object, `disabled`/`autoApprove` compatibility keys, secret literals, unrestricted cloud-write registration, or remote URL is present. Runtime interoperability, package availability, credentials, and permissions remain unverified until the human performs the approved fresh-session checks.

This candidate does not activate servers or controls. Global settings, credentials and Phase 2 remain outside this preparation.
