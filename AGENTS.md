# Agent instructions

Read `DESIGN.md` before changing how devices, rooms, histories or connections work, and update it
when a change makes it untrue.

## Checks

- CI runs `task lint:fc`, `task test:fc`, `task test:doc`, `task spellcheck`, `task unused` and
  `task cooldown:check`. It does not check formatting, so run `task format` yourself.
- `task test:clipboard` runs the tests that take over the OS clipboard. CI runs them, and `task test`
  leaves them out.
- `task build:goreleaser` is the only local check that compiles the musl and Windows ARM64 binaries.
  Run it after changing the release setup, or code or dependencies specific to one platform.

## Changelog

A pull request with a user-facing change (a feature, a fix users can notice, a behavior or breaking
change) adds one bullet under `## Unreleased` in `CHANGELOG.md`: a bold one-line statement of what
users notice, optionally followed by one short sentence naming the config key, command or flag.
Lead a breaking change with `**Breaking:**`.
CI, tooling, tests, refactors and dependency bumps get no entry.

## Releases

A release moves the `## Unreleased` entries under a new `## vX.Y.Z` heading and then runs
`bumpversion patch --allow-dirty` (or `minor`), which commits `CHANGELOG.md` with the new version and
tags it. Pushing the tag publishes the binaries and the Homebrew cask.

yoink stays at `0.x`.
A release is a minor one when `## Unreleased` holds a `**Breaking:**` entry, and a patch otherwise.
A patch keeps these surfaces stable:

- the CLI: its flags, their values and their defaults;
- the config directory: the keys of `config.toml`, and `device.key`, which is the device's identity;
- the sync protocol: devices whose `PROTOCOL_VERSION` differs refuse each other, so raising it is a
  breaking change;
- the web UI's page addresses, such as `/r/<name>`.

The crates are internal layers of the `yoink` binary, so their Rust APIs carry no promise.
Neither do `/api` and `/ws`, which serve only the web UI of the same binary.
