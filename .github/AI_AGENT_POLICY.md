# AI Agent Configuration Policy

This document records the upstream policy for AI coding-agent configuration in
this repository (Codex, Claude Code, Cursor, and similar tools that read project
instruction files). For the policy on AI-assisted **contributions** (disclosure,
accountability, quality standards), see
[`AI_POLICY.md`](AI_POLICY.md).

## Decision: no agent hooks in upstream

**Agent hooks are not allowed in the public / upstream tree.**

Executable agent hooks (for example Claude Code `hooks/` scripts wired through
`settings.json` / skill-trigger configs) were removed before publication. Those
hooks ran shell commands on tool-use and related agent events. That execution
model is a supply-chain risk: a compromised or poorly reviewed hook can run
arbitrary commands in a developer or CI environment with the privileges of the
agent session.

### What replaces hooks

There is **no hook-based enforcement** in upstream. The replacement is
**advisory project guidance**:

| Allowed upstream                                                  | Role                                                               |
| ----------------------------------------------------------------- | ------------------------------------------------------------------ |
| `CLAUDE.md`, `AGENTS.md`, and other repository agent instruction files | On-demand agent instructions                                       |
| `.agents/skills/**`                                               | Canonical skill documents maintainers choose to ship               |
| `.claude/skills/**`                                               | Tracked repository symlinks to `.agents/skills/**` for Claude Code |
| `.claude/commands/**` (when present)                              | Slash-command prompts as markdown                                  |

Skills and commands are documentation loaded by the agent. They are **not**
executable hooks and must not invoke shell wrappers as part of agent lifecycle
events.

Local-only hook experiments (if any) stay on the contributor machine and must
never be committed.

## Private local agent settings

Local agent settings must not ship publicly. Root [`.gitignore`](../.gitignore)
ignores `.claude/*` by default and selectively un-ignores only the shared
skills (and commands, when present). In particular the following stay private:

- `.claude/settings.json` and `.claude/settings.local.json`
- `.claude/hooks/` and any other non-skill / non-command agent runtime files
- `CLAUDE.local.md`, `AGENTS.local.md`
- Editor/AI local dirs such as `.cursor/`, `.gemini/`

Do not force-add ignored agent settings or hooks in a pull request.

## Who may change skills and related agent docs

| Path                                             | Ownership / review                                                                                                           |
| ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| This policy (`.github/AI_AGENT_POLICY.md`)       | `@syntara-orchestration/syntara-leads` (see [CODEOWNERS](CODEOWNERS))                                                        |
| Root `CLAUDE.md`, `AGENTS.md`, and other agent instruction files | Same reviewers as the area of the change; treat policy-affecting edits as governance                                         |
| `.agents/skills/**` and `.claude/skills/**`      | Owning product team per [CODEOWNERS]; `.claude/skills/**` links to `.agents/skills/**`                                       |
| Re-introducing hooks or shipping `settings.json` | **Not permitted** under this policy. Requires an explicit policy revision reviewed by `@syntara-orchestration/syntara-leads` |

### Review bar for skill and instruction changes

Pull requests that change shared agent skills or instruction files should:

1. Keep content product-neutral and safe for a public repository (no internal
   hostnames, private Slack channels, credentials, or org-only runbooks).
2. Prefer linking to public docs over embedding internal process.
3. Stay advisory — do not add executable hook wiring.
4. Get review from the CODEOWNERS team for the touched paths.

## Decision: which skills stay in this repository

**Skills under `.agents/skills/` may be shipped in this repository only when
they help contributors implement, test, or review Execution Plane changes and
are safe to publish.** The repository is the source of truth for any skill it
ships; do not replace it with a private copy.

Codex discovers repository skills under `.agents/skills/`. Claude Code discovers
project skills under `.claude/skills/`. Keep tracked relative symlinks in
`.claude/skills/` pointing to the canonical `.agents/skills/` directories.
Codex reads the canonical directories directly; Claude Code uses the symlinks
at its project discovery path. This keeps one maintained copy while giving each
tool its expected discovery path.

### The test (apply before adding or expanding a skill)

A skill belongs **in this public tree** if a contributor with only this
repository needs it to implement, test, or review correctly — and the text is
safe to publish.

A skill (or a section of a skill) must **stay out of this tree** if it contains
any of:

| Must not appear in `.agents/skills/` | Examples                                                        |
| ------------------------------------ | --------------------------------------------------------------- |
| Secret **values**                    | Passwords, tokens, API keys, cookie dumps                       |
| Org-only infrastructure              | Internal hostnames, VPN-only URLs, private CI dashboards        |
| Org-only process                     | Private chat channels, internal runbooks, org-only tracker IDs  |
| Contributor machine paths            | Home directories, local clone paths                             |
| Product overlay config               | Private doc bases, branded URLs injected only on private builds |

### CRITICAL: secrets handling vs secret values

**Secret values must never appear in a skill.** How to **avoid leaking** a
secret must stay public: agents working from this repository must not print
secret environment variables or read files under `.secrets/` unless the task
explicitly requires runtime use without logging the value.

Org-specific overlays (issue trackers, private MCP wiring, product doc URLs)
belong in **local** files this policy already ignores (`CLAUDE.local.md`,
`.claude/settings.local.json`) or in a private add-on that **adds** overlay
skills. That add-on must not become a second, independently edited copy of the
files below.

If a consumer vendors these files, re-copy from this repository after merge.
Do not edit the vendored copy as the source of truth.

## Related contributor docs

- Repository-specific `AGENTS.md` or `CLAUDE.md`, if the project adds them.
