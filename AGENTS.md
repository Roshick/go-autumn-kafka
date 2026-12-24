# AGENTS.md

Guidance for AI coding agents working in this repository.

## Commits and releases

This repository is released automatically by [go-semantic-release](https://github.com/go-semantic-release/semantic-release) on every push to the default branch. Versions are derived from commit messages:

- `fix:` → patch release
- `feat:` → minor release
- `BREAKING CHANGE:` / `BREAKING CHANGES:` footer or `!` after the commit type (e.g. `feat!:`) → **major release**

**Never add `BREAKING CHANGE` footers or `!` modifiers to commits.** A major release is not desired: this is the Go module `github.com/Roshick/go-autumn-kafka`, and a v2 release would require a new module path (`/v2`) that forces every consumer to migrate. Go's versioning conventions allow breaking changes within the v1.x line, so that is the preferred route.

If a change is breaking for consumers (public API, generated clients, etc.):

- Keep it within the v1.x line so it ships as a **minor** release.
- Document it in the commit **body** (e.g. `Breaking for consumers: ...`) and in the pull request description — just never use the literal `BREAKING CHANGE:` footer prefix, which release automation keys on unconditionally.
