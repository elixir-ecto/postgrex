# Contributing to Postgrex

Postgrex is a PostgreSQL driver built on
[db_connection](https://github.com/elixir-ecto/db_connection).

## Before you start

- Questions go to [ElixirForum](https://elixirforum.com/tag/ecto). Proposals for
  new ideas go to the [mailing list](https://groups.google.com/g/elixir-ecto),
  not the issue tracker.
- For anything larger than a bug fix, discuss it first. Maintainers often steer
  features toward existing hooks such as `after_connect`, or toward building the SQL yourself.
- Postgrex only supports types that ship with PostgreSQL itself. Third-party
  extensions such as pgvector belong in their own packages.

## Development setup

See the [Contributing section of the README](README.md#contributing) for
cloning, `pg_hba.conf` changes, and running `mix test`. You need `psql` on your
`PATH` and the Elixir version required by `mix.exs`. Beyond the README:

`test/test_helper.exs` connects as the `postgres` superuser (override with
`PGUSER`/`PGPASSWORD`; it also reads `PGPORT`) and drops and recreates the
`postgrex_test` databases and some roles on every run, so do not point it at a
server holding data you care about. It needs the `en_US.UTF-8` locale.

Some tests are skipped automatically when your server lacks the feature:

- `ssl`: needs `ssl = on`.
- `unix`: needs a socket at `$PG_SOCKET_DIR/.s.PGSQL.$PGPORT` (default `/tmp`).
- `logical_replication`: needs `wal_level=logical` (the helper prints the
  `ALTER SYSTEM` commands to run).
- `min_pg_version`: tests for newer PostgreSQL features.

CI runs PostgreSQL 9.4 through 18 in Docker with SSL and `wal_level=logical`
enabled; `.github/workflows/ci.yml` is the reference setup.

## Before you push

CI runs `mix test` against every PostgreSQL version above. One extra job
(Elixir 1.19, PostgreSQL 18) also runs:

```
mix format --check-formatted
mix deps.unlock --check-unused
mix compile --warnings-as-errors
```

Run these locally before opening a PR.

## What reviewers ask for

### Code

- **Build binaries as iodata.** Avoid `<>` and `Enum.join` when encoding; return
  lists and let the caller call `IO.iodata_to_binary/1`.
  When accumulating a list, prepend and reverse once at the end.
- **Pattern match in function heads and guards** instead of `case`/`if` chains or
  string splitting.
- **Extensions match on the binary `send` function** (for example
  `use Postgrex.BinaryExtension, send: "box_send"`), not on `type`, so they
  compose with array and range extensions.
  Add a new extension to the list in `Postgrex.Utils`, keeping it sorted by name.
- **Validate user input in the client** (the `Postgrex` module), before it
  reaches the connection process, and reuse an existing exception such as
  `Postgrex.Error` or `ArgumentError` rather than adding a new one.
- **Do not defend against things a conforming server cannot send.** Let it crash
  or raise `FunctionClauseError`, and avoid catch-all clauses that silently drop
  data.
  Likely user mistakes are different: give those a clear error.
- **Error messages start with a lowercase letter**.
- **Match PostgreSQL errors on the error code, not the message**, because
  messages can be localized.
- **Read configuration at runtime**, and put defaults under `def application` in
  `mix.exs`, not in a compile-time setting.

### Compatibility

- **Keep existing behavior.** New behavior that could surprise current users
  should be opt-in through an option, not a changed default.
- **Do not raise the minimum Elixir, OTP, or dependency versions** to work around
  a bug in an older release; users should upgrade instead. Maintainers are
  conservative here.
  If a supported version does change, update the CI matrix too.

### Docs and typespecs

- **Document every new option** in the `Postgrex.start_link/2` docs and add it to
  `@type start_option` or the relevant typespec.
- **Keep the first paragraph of a `@moduledoc` or `@doc` to one short sentence**;
  ExDoc uses it as the summary.

### Tests

- **Put tests in the existing file for that area** (`query_test.exs`,
  `login_test.exs`, ...) rather than a new file per feature.
- **Do not use `Process.sleep/1` to wait.** Use `assert_receive`, a message sent
  from a callback, or a tracer.
- **Show the new code path actually ran.** For example pass a bad option and
  assert the failure, or assert on the callback having been called.
- **Gate version-specific tests with `@tag min_pg_version: "14.0"`**, and do not
  test PostgreSQL's own behavior or bugs on versions that lack a feature; those
  tests break when CI changes.
- **Restore any environment variable you change** in an `after` block, so a
  failing test does not leak into others.

### Pull requests

- **Keep the diff focused.** No unrelated renames or reformatting, no editor
  files such as `.DS_Store`, and rebase instead of merging
  `master` in.
