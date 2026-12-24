# Development requirements

- Use Rust 1.100.0, edition 2024, and the existing Cargo workspace. Preserve
  the `knotrel-core` MSRV of Rust 1.98.1 and verify it separately.
- Keep graph algorithms synchronous in `knotrel-core`; HTTP belongs in `knotrel-server` and uses Axum.
- Write code, comments, Rustdoc and project documentation in English.
- Document every public item, including structs, enums, variants, fields, traits, functions and methods. Explain errors and provide examples where useful.
- Document nontrivial private algorithms: invariants, correctness, time/space complexity, and whether bounds are worst-case, expected or amortized. Cite sources when implementing published algorithms.
- Inherit workspace lints in every crate. Do not suppress missing documentation or introduce unsafe code.
- Preserve Cargo.lock. Use stable Rust features and minimal dependencies.
- Verify formatting, Clippy with warnings denied, workspace tests/doctests, and Rustdoc with warnings denied.
- Every server HTTP API change must update `docs/openapi.yaml` in the same
  change: routes, methods, request/response schemas, headers, status/error codes,
  defaults, limits and conditional behavior. Keep it aligned with the
  implementation and `docs/http-api.md`; Markdown documentation alone is not
  sufficient. Validate the specification and relevant API contract tests before
  considering the change complete.
- Keep benchmarks reproducible. Never present unmeasured performance claims or compare different consistency/result contracts.
- Do not commit or push unless the user explicitly asks for it.

## Operational console (`console/`)

- Keep the console outside the Cargo workspace. Cargo builds, server
  installation and the Rust binary must never require Node.js or embed console
  assets. The console version (`console/package.json`; no separate tag, it ships
  under the release tag `v*`) equals
  the Rust workspace version (lockstep: console, server and core share one
  number, see `CONTRIBUTING.md`), and the console is released only through
  [the console release procedure](docs/releases/console-release.md).
- Toolchain: Node 24.22.3 LTS (`console/.nvmrc`) with npm 11; exact dependency
  versions and the committed `package-lock.json`. npm is development tooling
  only (`"private": true`); do not add runtime dependencies to the container
  image, install scripts or an npm publication without an explicit decision.
- `docs/openapi.yaml` is the wire contract. After changing it, run
  `npm run generate:api` in `console/` and commit the regenerated
  `src/api/generated/openapi.ts` and the `knotrel.openapiSha256` digest
  (`npm run check:api` fails otherwise). Update `knotrel.supportedServer` and
  `docs/console.md` when compatibility changes. Generated types do not validate
  responses: extend the runtime decoders in `src/api/decode.ts` too.
- Never convert node IDs, revisions, generations or counts to a JavaScript
  `number`; parse JSON with `src/api/lossless-json.ts`. Render server text as
  text, never HTML. Never retry mutations automatically.
- Use only existing HTTP endpoints. Report a missing capability instead of
  adding a server endpoint for the console.
- The container gateway forwards only `GET /health`, `GET /ready`,
  `GET /v1/info`, `GET /v1/stats`, `POST /v1/operations`, `POST /v1/batch`,
  `GET /metrics` and the read-only inspection routes (`GET /v1/nodes`,
  `/v1/nodes/{id}`, `/v1/nodes/{id}/edges`, `/v1/edges`), plus `GET /v1/graphs` and
  `GET /v1/graphs/{graph_id}` (no graph mutations). It relays no request
  header with the `X-Knotrel-Auth-` prefix unless `KNOTREL_CONSOLE_FORWARD_GATEWAY_IDENTITY=on`,
  and then only `X-Knotrel-Auth-Subject`, `-Tenant` and `-Roles` (the gateway in
  front must overwrite them). Feeder routes are never
  forwarded. Changing that list, the relayed headers, the `Host`/`Origin` checks or the upstream
  configuration is a security change: update `docs/console.md`,
  `console/deploy/nginx-gateway.conf` and `console/scripts/smoke-container.sh`.
- Inspection routes must stay read-only, bounded per page (scan budget) and
  free of graph-proportional work per request. A change to their cost or to the
  node index updates `docs/console-inspection-costs.md` with a new measurement
  against criteria declared beforehand.
- Verify in `console/`: `npm run check` (formatting, ESLint, TypeScript,
  OpenAPI drift, unit tests with at least 80% statements, branches, functions
  and lines, production build), `npm run test:e2e` against a freshly built
  `knotrel-server`, and for container or gateway changes
  `scripts/smoke-container.sh`. Do not exclude handwritten logic from coverage.

## Before release

Follow [the release procedure](docs/releases/release-procedure.md); this list
covers what is easy to miss. Check every item on the exact candidate commit.

- **Crate docs (crates.io and docs.rs):** for every item under "What is new"
  in the release notes, update:
  - `crates/*/src/lib.rs` crate-level `//!` docs (the docs.rs landing page),
    with a doctest where an example helps;
  - `crates/*/README.md` (the crates.io page);
  - the main `README.md`, `docs/http-api.md` and `docs/openapi.yaml` for any
    new public type, `KNOTREL_*` variable or HTTP operation.
  Mark unreleased features as such until publication, and never link to
  release assets that do not exist yet.
- **Preview what will be published:** `cargo package --list -p <crate>` and
  `cargo doc --no-deps -p <crate>`; run `python3 scripts/check-crate-docs.py`
  (it checks version references only, not coverage).
- **Versions:** workspace version, the `knotrel-core` dependency version,
  `Cargo.lock` and `console/package.json` (with its lockfile) agree with the
  release (lockstep, see `CONTRIBUTING.md`).
- **Console compatibility (mandatory, from v0.9.0):** run the console's
  browser tests against a server built from the release candidate and against
  the previous release's server; only then set `knotrel.supportedServer` and
  the statement in `docs/console.md` to the versions verified, never wider
  ([compatibility policy](docs/compatibility.md#5-console-and-server-compatibility)).
  Record the result in the release notes.
- **Public API snapshot:** the `public API` CI job passes (snapshot equal to
  the code, every public item classified, `docs/stability.md` consistent).
- **API compatibility:** the `API compatibility` CI job passes against the
  previous release (public Rust API and OpenAPI); any approved breaking
  change follows the deprecation rule of `docs/compatibility.md` and is listed
  in the release notes.
- **Documentation website (`docs/index.md`, `docs/architecture-site.md`):**
  update it for the release like the README: release status, what is
  available versus planned, links to the new release notes and to new pages.
  Check that it builds (`python3 scripts/prepare-docs-site.py <dir>`, then the
  `Documentation site` workflow) and that new pages are linked from it.
- **User-facing performance pages:** add the release to
  `history/performance-by-version.md` in knotrel-benchmarks (the previous
  comparison moves unchanged to `history/performance-history.md` there) and to
  the README performance section here, with no claim beyond the qualification
  and its maintainer decisions.
- **Release surfaces:** `scripts/check-release-surfaces.py` checks the pages listed in `docs/releases/release-surfaces.toml`; the `release-docs` skill (`.claude/skills/release-docs/SKILL.md`) proposes their updates for review.
- **Release notes:** the "Outstanding release gates" section reflects the
  current state. The last change before the tag sets the status to
  `**Status: released <date>**`: the GitHub Release body is taken from the
  notes at the tag, and `scripts/check-release-notes.sh` (run by the release
  workflow, dry runs included) rejects a draft status.
- **Evidence:** release code of the final commit identical to the measured
  candidate (or re-measured); raw evidence stored with checksums.
- **CI and dry run:** all CI on all three platforms and the release dry run
  passed on the final commit; the deployment and rebuild smoke test repeated.
  Pull requests do not run the macOS jobs: see section 3.5 of
  `docs/releases/release-procedure.md`.
- **Tags:** signed tag (`git tag -s`, `git verify-tag`) in knotrel and the
  matching tag in knotrel-benchmarks.
- **After publication:** remove "unreleased" labels, update installation
  examples, and close or relabel the release's version-labelled issues.

## Benchmark documentation lives in knotrel-benchmarks

Maintainer decision of 2026-11-29 (knotrel#182):

- Open **every** benchmark documentation pull request in
  [`knotrel/knotrel-benchmarks`](https://github.com/knotrel/knotrel-benchmarks)
  only. This covers qualification plans, amendments, protocols, measurement
  criteria, comparisons between versions, results and limitations. Do not open
  a documentation pull request in this repository for any of these, not even to
  add a paragraph to a page that has moved.
- The documentation must be reachable from the public benchmark site
  (https://knotrel.github.io/knotrel-benchmarks/, **Campaigns**): every
  campaign has a page there with its summary and links to its plan, reports and
  canonical evidence.
- This repository keeps the release procedure, the product release criteria,
  the release notes with their release decisions, and links to the canonical
  benchmark pages. On the release issue, post a comment with the maintainer's
  authorization, the plan link and, later, the results link.
- The pull request that moved the existing documents (the qualification plans,
  the v1.0 criterion-3 evidence, performance by version, the performance history
  and the archived v0.3.0 plan) is the only exception. Their old paths are short
  pages with the new address, and redirects on the documentation site; do not
  add content to them.

## Git & Naming Rulesets

- **Branch Naming**: All branches must follow the pattern:
  `^(feature|bugfix|fix|hotfix|docs|chore|refactor|test|ci|dependabot)/.+$`
  Allowed prefixes: `feature/`, `bugfix/`, `fix/`, `hotfix/`, `docs/`, `chore/`, `refactor/`, `test/`, `ci/`, `dependabot/`.
- **Commit Messages**: All commits and PR titles must follow Conventional Commits matching:
  `^(build|chore|ci|docs|feat|fix|perf|refactor|revert|style|test)(\([a-z0-9_./-]+\))?!?: .+$`
  Examples: `feat(core): add pruning`, `fix(server): handle zero capacity`, `chore: update dependencies`.

## Architecture decision records

Maintainer decision of 2026-11-29 (knotrel#224). ADRs live in
`docs/architecture/NNNN-short-title.md`, numbered in sequence.

- **One decision per ADR.** Each ADR covers one choice that can be reviewed,
  accepted or superseded independently. Split a design that bundles several
  choices into several short ADRs that link each other.
- **Four sections only:** Context, Decision, Alternatives considered,
  Consequences. Keep it short; the status line names the issue and the PR and
  marks which decisions the maintainer has approved, with the date.
- **Operational details go to their natural source**, and the ADR links them
  instead of repeating them: wire formats, identifiers and routes in the API
  contract (`docs/http-api.md`, `docs/openapi.yaml`); `KNOTREL_*` variables in
  the configuration guide (`docs/http-api.md#startup-configuration-and-engine-selection`);
  crate and API stability in `docs/stability.md`; work packages, sequencing and
  dependencies in the development plan (the issues and
  https://github.com/knotrel/knotrel/issues/183); measurement plans and results
  in knotrel-benchmarks. Mark anything not yet implemented as planned.
- **Implementation details open for review** belong to the issue of the work
  package that settles them, not to the ADR.
- Never rewrite an accepted ADR's decision: supersede it with a new ADR and
  link both ways.

## Planning

Track future work in GitHub issues with a version label and priority label. https://github.com/knotrel/knotrel/issues/183 records coverage and dependencies. Do not create a parallel planning file; retain historical measurement provenance unchanged. Feature issues follow the [Definition of Done](CONTRIBUTING.md#definition-of-done-for-feature-issues).
