## Project Overview

AmoebaGraph is a graph database library built on Aspen, written in Scala 3. `README.md` describes it for users.
`docs/Design.md` describes the design as implemented: the storage model, transactions, key trade-offs, the workloads it
suits and those it does not. The dated specs in `docs/superpowers/specs/` record how each part was decided; open work is
in `Backlog.txt`.

**Keep `docs/Design.md` current.** Every important design decision, and every change that affects what it describes
(the stored format, commit behaviour, limits and defaults, trade-offs, suitable and unsuitable workloads, operational
requirements), updates `docs/Design.md` in the same change.

## Aspen
- Aspen is a library here: `sbt publishLocal` in an Aspen checkout (normally `../aspen`) publishes its classes and its test
  fixtures. **Rerun it after every Aspen change**, or this repository keeps building against the old jars
- This is an ordinary user of Aspen, with no special access to its internals. If something needed is `private[aspen]`, it
  has to become public API in Aspen. Do not put code in a package under `io.github.aspen_ddp.aspen`.
  `AspenBoundarySuite` enforces this, and that neither Aspen's server nor the `aspen` program is used
- Aspen's invariants apply to every transaction. Read its root `CLAUDE.md` first (the pin rule, one update per object per
  transaction, storing the pointer of every object allocated), then its `client/CLAUDE.md` and `client/tkvl/CLAUDE.md`
- Shared libraries (scaffeine, scribe, scopt, os-lib) come with Aspen, in its versions. `build.sbt` lists only what Aspen
  does not use

- Every AspenClient used with a database must register `GraphDatabase.typeFactories` (its `userTypeFactories`,
  as AmoebaFS does). They hold AmoebaGraph's types that Aspen decodes by type UUID: `PropertyTreeRootManager`,
  `LabelTreeRootManager` and `IndexTreeRootManager`, carried by the finalization actions of property tree, label tree
  and property index tree writes, and the system tasks `VertexCleanupTask` (a durable vertex removal),
  `IndexBuildTask` (an index build) and `IndexDropTask` (a dropped index's deletion). A type UUID there never changes.
  Tests get them from `GraphTestSuite`
- Aspen hosts run those finalization actions and system tasks too, so every host needs AmoebaGraph's jar loaded:
  placed under `<host-dir>/jars/<version>/` and the host started with `aspen host <host-dir> --load-jars=<version>`
  (Aspen's UsageGuide, "Loading Your Types into Hosts"). The host finds `impl.AmoebaGraphTypes` through the
  ServiceLoader file `src/main/resources/META-INF/services/io.github.aspen_ddp.aspen.client.AspenTypeProvider`. A new
  type goes into `AmoebaGraphTypes`, which both lists come from

## Layout
Package root: `src/main/scala/io/github/aspen_ddp/amoebagraph/`

| Package | Holds |
|---|---|
| (root) | The public API: `GraphDatabase`, `GraphTransaction`, `Vertex`, `Edge`, `GraphId`/`TypedId`, `DatabaseConfig`, `Direction`, `GraphReads`, `TombstoneCleanup`, `TombstoneCleanupSettings`, `SweepReport`, `UserSnapshot`, `PropertyIndex`, `IndexedElement` (an index's element kind, vertex or edge), `IndexState`, `Bound` |
| `impl` | `Limits`, `DatabaseRoot`, `Indexes`, `Allocation`, `ObjectReads` (every read of stored objects), `TransactionReads` (a transaction's remembered reads), `IndexWalks`, `PropertyTree` and its `PropertyTreeRootManager`, `LabelTreeRootManager` (label trees), both on `DeletableTreeRootManager` (a deleted tree's pending finalization actions complete), and the type registration: `AmoebaGraphTypes` (the `AspenTypeProvider`) and `StaticTypeRegistry` |
| `impl/records` | The persisted records and their encoding, property index entries included (`LabelEntry`, `UniqueEntry`, and `EdgeIndexEntry` for both kinds of edge index) |
| `impl/plan` | The pure planners: `PropertyPlanner`, `EdgeListPlanner`, `ReservedPointer` |
| `impl/commit` | Committing a transaction to Aspen: `CommitLoop`, `CommitAttempt`, `AttemptPlanner` (reads and plans an attempt with the pure planners), `Operation`, `ReadSet`/`ReadValidation`, `IndexStaging`, `PropertyIndexStaging` (a commit's property index entries and catalog guards), `Recognition` |
| `impl/tombstones` | Deleting index tombstones: `TombstoneDeletion` (the rule and a batch's delete), `TombstoneSweep`, `RecentTombstones` (the queue) and `CleanupService` (the queue's drain and the sweep timer, behind `GraphDatabase.startTombstoneCleanup`) |
| `impl/removal` | Durable vertex removal after its commit: `VertexCleanup` (one step), `CleanupBatch` and `CleanupPlan` (a step's batch, which deletes its edges' property index entries), and `VertexCleanupTask` (the Aspen system task that runs the steps) |
| `impl/index` | Property indexes: `IndexCatalog` (the catalog's vertex and edge label keys, and generation), `IndexKeys` (index tree keys), `IndexTrees` and `IndexTreeRootManager` (the trees and their hosts), `IndexAdmin` (declare, drop, list), `IndexLookups` (vertex and edge lookups), `HeldEntry` (an entry as staging and builds compare it), `IndexBuild`, `EdgeIndexBuild` (an edge index's build step) and `IndexBuildTask` (the build), `IndexDrop` and `IndexDropTask` (deleting a dropped index's tree) |
| `impl/users` | The users of a database: `Credential` (a stored password hash, and the name and password rules) and `UserStore` (the users tree under the root's `users` key, behind `GraphDatabase.putUser` and the rest) |
| `cmdline` | The command line program |
| `error` | The errors the database reports |

## Building and Testing
- `sbt test`, or `sbt 'testOnly *TestName -- -z "test substring"'` for one test
- Tests run a whole Aspen system in memory with Aspen's fixtures (`IntegrationTestSuite`, `TestNetwork`), which come from
  its test jar

## Development Rules
- Prefer Scala 3 "quiet mode" syntax. Braces should still be used when they clearly enhance readability
- Prefer indented if/then/else syntax. Avoid single lines e.g. "if a == 1 then value" unless it enhances readability
- Crash-only: there is no clean shutdown process
- Persisted formats are in `src/main/protobuf/amoebagraph.proto`, which must not import Aspen's `codec.proto`. Aspen values
  in them are bytes in the encodings Aspen defines
- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it allocates
- Aspen's `cmdline` toolkit (`CommandLineProgram`, `ClientSession`) is a work in progress; treat it as unstable
