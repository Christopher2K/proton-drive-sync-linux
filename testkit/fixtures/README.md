# Shared engine contract fixtures

These files are the language-neutral contract for the JSON-line control
protocol, the per-root state layout, and the logical SQLite schema. They are
consumed by the current Go engine tests **and** by the `pds-native` Rust
decoders, so the future Rust engine (`engine-rs/`) can be validated against the
exact same data.

**Ownership:** the Contract lane owns `testkit/fixtures/**`. The Harness lane
may read these files and rely on their contents, but must not edit them.
Changing a fixture is a contract change and needs deliberate review.

## Layout

```text
testkit/fixtures/
  README.md                     this file
  protocol/
    commands.json               every command line the engine accepts
    updates.json                every legacy update variant + omission rules
    snapshots.json              representative protocol-v1 Snapshots
  root-key/
    vectors.json                Rust-compatible per-root hashes + layout
  state/
    schema.json                 logical SQLite schema, migrations, meta keys
```

All files are UTF-8 JSON. Every file carries:

```json
{ "format": "pds-fixture/v1", "kind": "<file kind>", "...": "..." }
```

Unknown keys must be ignored by consumers. Fixture strings are never used as
real filesystem paths by tests; they are hashed or compared only.

## Protocol conventions

- `canonical_line` in `commands.json` is the **exact byte shape** emitted by
  `pds-native`'s `WireCommand::line()` without the trailing newline
  (`serde_json` emits object keys in sorted order). `accepted_lines` are extra
  spellings the Go engine must decode (the shell's own key order and the legacy
  serde tuple-indexed form `{"cmd":"SetMode","0":…}`).
- `line` in `updates.json` and `snapshots.json` is one complete engine line.
  Broadcast legacy updates carry an `instance` and a decimal-string `seq`;
  `Hello` snapshots do not advance `seq`.
- `go.expect` is the decoded **wire** JSON shape (so `"3"` and `3` are
  different values). `go.absent` lists keys that must not be present.
  `go.roundtrip` requires decode→marshal to reproduce the same JSON value.
- `pds_native.expect` is the Rust-decoded shape. In particular `cache_cap`,
  `cache_used`, and Snapshot `seq` must be decimal strings there, while legacy
  Status counts remain JSON numbers. `pds_native.absent` lists dotted paths
  that must decode to `None`/empty.
- Legacy `Status` and `Inbox` fields are `omitempty`: a nil `cache_cap`, a zero
  count, or an empty list is **omitted** from the line. Protocol-v1 `Snapshot`
  sections are replace-only and always present: `cache_cap` is `null` for
  unlimited, zero counts are the decimal string `"0"`, and inbox lists are `[]`.
- `status` is absent from a Go-produced Snapshot before the first real Status.
  An explicit `"status":null` is also accepted input and folds to the same
  "no Status yet" state.

## Root key and state

`root-key/vectors.json` pins `RootKey` / `root_key`: the Rust
`std::hash::DefaultHasher` (SipHash-1-3, zero keys) over `Path::hash`, printed
as 16 lowercase hex digits (`%016x`). Column names and migration order in
`state/schema.json` mirror `engine-go/internal/db`; both engines must open the
same `state.db` file.

## Adding a case

1. Add the case to the relevant `cases` array with a unique `name`.
2. Fill both consumer sections (`go`, `pds_native`) or omit a section only when
   that language does not produce that direction (e.g. Rust never emits
   updates).
3. Run the focused consumers:

   ```sh
   (cd engine-go && go test ./internal/protocol ./internal/session ./internal/mode -short)
   (cd ext/pds-native && cargo test --lib protocol::tests)
   ```
