# br-drive

> [!IMPORTANT]
> **This repository is maintained for BotResources and its authorized clients.**
> It is published under Apache-2.0 and made available read-only for visibility and
> reuse. The Apache-2.0 license governs your rights to use, modify, and fork the code;
> the rest of this notice describes our operational stance, not a legal
> restriction.
>
> **We do not accept external pull requests, issues, or support requests.**
> Issues and Discussions are disabled. PRs from accounts that are not on the
> internal contributor allowlist will be closed without review. Forks are
> permitted by Apache-2.0 and we do not (and cannot) prevent them; we simply do not
> monitor, support, or accept contributions from forks outside the BR
> commercial relationship.
>
> - Clients with a commercial relationship: contact your BR account manager.
> - Security reports: see [SECURITY.md](SECURITY.md) (private email channel).
> - This is not a community-supported project. No support is provided through
>   GitHub.

The "file collection" domain for services built on
[`br-service-engine`](https://github.com/BotResources/br-service-engine):
drives, files with a virtual path, verified direct-to-storage uploads, per-page
markdown renditions and extracted images, file renditions (binary files a runner
derives from the source), labels, and the processing pipeline that hands a file
to a runner and stores what comes back. It is a **library**, not a
service: a host service embeds it as one slice, in its own database (schema
`drive` beside the host's schema) and under its own object-storage prefix. There
is no shared drive process anywhere and nothing flows between two hosts' files.
The library is content-blind — it never parses a file — and the host decides
access: every gesture asks the host's gate first, the library holds no
permission model of its own.

Two crates share one workspace version: the `br-drive` library and
`br-drive-example`, the fictional `workspace` service that embeds it — the
example host is the library's executable spec. Not published on crates.io: the
git tag is the release.

## Install

The workspace's MSRV is Rust 1.94 — the floor of the pinned `contract-jobs`
0.7.0, ahead of the engine's own 1.89. Since 0.7.0 the library needs a Jobs
service that serves `contract-jobs` 0.7 (`svc-jobs` ≥ 0.6): every step's job
is created on `job.create.v3`, with a Passport.

```toml
[dependencies]
br-drive = { git = "https://github.com/BotResources/br-drive", package = "br-drive", tag = "v0.10.1", version = "0.10.1" }
```

The `version` beside the `tag` is required: a tag-only git dependency carries a
`*` version requirement, which `cargo-deny`'s `wildcards = "deny"` rejects.
`br-drive` pins one exact engine tag per minor; a host pins the same engine tag.

| br-drive | `br-service-engine` |
|---|---|
| 0.1 | `v0.3.0` |
| 0.2 | `v0.3.4` |
| 0.3 | `v0.3.4` |
| 0.4 | `v0.3.4` |
| 0.5 | `v0.3.4` |
| 0.6.0 – 0.6.2 | `v0.4.0` |
| 0.6.3 | `v0.4.1` |
| 0.6.4 – 0.6.5 | `br-service-engine/v0.4.2` |
| 0.7 | `br-service-engine/v0.4.2` |
| 0.8 – 0.9.0 | `br-service-engine/v0.4.2` |
| 0.9.1 – 0.10 | `br-service-engine/v0.5.0` |

## What a host writes

The engine's "library slice" path, exactly as `example-lib-roster` does it:

1. Implement `br_drive::DriveHost` on the host's principal type (below).
2. Embed the slice at the host's prefix and principal in `compose_service!`:

   ```rust
   service_engine::compose_service! {
       principal = crate::kernel::AppPrincipal;
       prefix = workspace;
       slice workspace ["workspace"] { query = …, mutation = …, subscription = … }
       slice drive ["drive"] from br_drive::drive_slice { query = drive::DriveQuery, mutation = drive::DriveMutation, subscription = drive::DriveSubscription }
   }
   ```

3. Pass `br_drive::migrations()` in `BootPlan.libraries`; `migrate` applies the
   engine set, then the library set (schema `drive`, band
   `9_121_000_001..=9_121_999_999`), then the host's, and grants the app role
   every schema. Configure object storage (`EngineConfig::with_blob_storage`);
   the library registers its three blob kinds (`drive_source`, `drive_image`,
   `drive_rendition`) when storage is configured.
4. Create and delete drives from the host's own mutations, in the host's own
   transaction: `br_drive::create_drive::<AppPrincipal>(cx, &workspace_row,
   created_by)` and `br_drive::delete_drive::<AppPrincipal>(cx, id)` (cascades
   to the files and releases their blobs). A drive has no name and no row of
   its own on the wire: it is created **from** its host object and takes that
   object's key, so its id is the host object's id by construction (there is
   no id parameter to get wrong); it is the unit of visibility and the root of
   the cascade, nothing else. A host whose `DriveOwner` is
   `br_drive::NoDriveOwner` has no host object to refresh and calls
   `br_drive::create_unowned_drive::<AppPrincipal>(cx, id, created_by)` with an
   id of its choosing instead — nothing in the library relies on it then.
   A host that deletes a drive from a **reaction** (a roster retraction
   removing a person's collection, say) calls
   `br_drive::delete_drive_in_reaction::<AppPrincipal>(cx, id)` instead (see
   [Drives from a reaction](#drives-from-a-reaction)), and a host that closes
   a collection calls `br_drive::freeze_drive::<AppPrincipal>(ops, &meta, id)`
   in its own gesture (see [Freezing a drive](#freezing-a-drive)).
   `br_drive::set_metadata(ops, principal, file_id, metadata)` writes the
   host's free JSON on a file after asking the host's gate for that
   principal (`SetMetadata { file }`; an unchanged value is
   `NOTHING_TO_CHANGE`),
   `br_drive::edit_page_markdown(ops, principal, file_id, number, markdown)`
   edits a page of a file in the host's own mutation (since 0.10.1, see
   [Facts](#facts-handed-to-the-host)), and `br_drive::drive_of` answers which drive a file
   belongs to. A host that wants a file its users may not rename, move or
   delete says so in its own gate (the example host refuses them on a file
   whose metadata holds `{"hold": true}`).

Every root field the library contributes is prefixed by the host; the value
types (`DriveFile`, `DriveDelta`, …) keep their names in every embed, so a
downstream project pins one `br-drive` version across all its services and
rolls them together. The host never writes to the `drive` schema directly.


### Embedding checklist

1. **Compose**: `slice drive ["drive"] from br_drive::drive_slice { query = drive::DriveQuery, mutation = drive::DriveMutation, subscription = drive::DriveSubscription }` under the host's `prefix`; every root below appears at that prefix.
2. **Principals**: the engine's `register_reaction_principal` must resolve `Actor::Service` — every Jobs fact and the library's four self-commands (`upload-deadline`, `image-landed`, `rendition-landed`, `source-promoted`) arrive as a service actor, and a resolver that rejects services parks all twelve reactions.
3. **`DriveHost`** on the principal — whose `Principal::passport()` must answer the caller's own Passport, as the gateway forwarded it (see [The chain's Passport](#the-chains-passport)): `SERVICE`, `RUNNER_SCOPE`, `type DriveOwner`, `VISIBILITY_DEPS`, the blob bounds (`SOURCE_MAX_BYTES`, `IMAGE_MAX_BYTES`, `RENDITION_MAX_BYTES`, the three `*_ORPHAN_AFTER`), `BULK_RESET_THRESHOLD`, `drive_gate`, `record_facts` (required), `visible_drives` (never a service principal), `admit` (the host's caller admission, asked first by every root), `display_name`, `upload_window`, `process_on_commit`, `erase_mode`, the two folder hooks.
4. **Fact table**: the host's own fact table (the reference table under [Facts](#facts-handed-to-the-host)), created by a host migration; `record_facts` inserts into it on the connection it is given. A host that copies the text of a page reads it there with `read_page` / `read_pages` (since 0.10.0, see [Facts](#facts-handed-to-the-host)).
5. **Migrations**: `br_drive::migrations()` in `BootPlan.libraries` — schema `drive`, band `9_121_000_001..=9_121_999_999`, disjoint from the engine's reserved range and from the host's own.
6. **Object storage**: `EngineConfig::with_blob_storage` (the library refuses to register without it); three blob kinds, `drive_source`, `drive_image` and `drive_rendition` (each with its bound and its orphan delay from `DriveHost`); an S3-compatible store that enforces POST-policy checksum conditions and answers `x-amz-checksum-sha256` on a checksum-mode `HEAD` — SeaweedFS 4.48 (what the example's suite runs against) or MinIO ≥ `RELEASE.2024-12-13` — and a public endpoint the browser and the runners can reach for the presigned POST and GET.
7. **Jobs**: a Jobs service serving `contract-jobs` 0.7 (`svc-jobs` ≥ 0.6: it takes `job.create.v3`); the outbox reaches `integration.cmd.jobs.>` and the eight `integration.evt.jobs.job.*.v1` subjects are on the `INTEGRATION_EVT` stream; the durables are named `{SERVICE}-drive-…`.
8. **Erase**: the engine's erase pipeline (`engine.eraser().erase(person)`) runs the library's `Erasable` in `DriveHost::erase_mode`; drives themselves are deleted by the host with `delete_drive`.
9. **Drives**: created and deleted from the host's own mutations (`create_drive` from the host object, or `create_unowned_drive` for a `NoDriveOwner` host, and `delete_drive` from a mutation registered with `register_bulk` and answered with `ack_bulk`), or deleted from a host reaction (`delete_drive_in_reaction`); frozen in the host's own gesture (`freeze_drive`); `set_metadata`, `drive_of` for curation; `file_counts` and `processing_counts` for a host view showing its drives' counts.
10. **Catalogue watch (optional, information only)**: a host booting through the engine's `run_service` / `BootPlan` starts it at the end of its `register` closure and lets it run until the process exits: `register: move |engine| { register(engine)?; br_drive::watch_runner_types_of(engine).detach(); Ok(()) }` (see `src/bin/service.rs` of the example). It runs on the engine's NATS handle and, since engine 0.4.0 hands its PostgreSQL pool to no caller, on a small pool of its own (at most two connections, connected lazily) on `DATABASE_URL` — the URL `run_service` boots the engine's pool from; without a usable `DATABASE_URL` it does not start and says so in a `warn`. A host assembling the engine by hand calls `br_drive::watch_runner_types(nats, pool)` once its boot can no longer fail and `CatalogueWatch::stop` at shutdown. The watch fills the local copy of Jobs' runner-type catalogue that the save's `unknownRunnerTypes` warning and `<p>RunnerTypes` read. Only a host that starts it needs the `PUBLISHED_LANGUAGE` KV bucket on its broker. Nothing waits for it and no launch consults it: a host without it launches every step all the same, reports every step's type as unknown at save and lists no type.

### The `DriveHost` seam

```rust
impl DriveHost for AppPrincipal {
    const SERVICE: &'static str = "workspace";          // the host service name
    const RUNNER_SCOPE: &'static str = "workspace:runner";
    const VISIBILITY_DEPS: Deps = Deps::from_bits(1 << OWNERSHIP_DEP);
    type DriveOwner = Workspace;                        // or br_drive::NoDriveOwner

    fn drive_gate(&self, request: &DriveRequest<'_, Self>) -> Gate { … }
    fn record_facts(conn, facts: &[DriveFact]) -> BoxFuture<…> { … } // required: insert into the host's fact table
    fn visible_drives(&self) -> Vec<Uuid> { … }
    fn admit(&self) -> Gate { … }                       // default admits; refuse whom the host does not admit, at every root
    fn display_name(&self) -> Option<String> { … }      // default None; names job.create's triggered_by
    fn erase_mode() -> EraseMode { … }                  // default Anonymise; Delete removes the person's files
    fn upload_window(&self) -> Duration { … }           // default 15 min
    fn process_on_commit(&self) -> bool { … }           // default true: the commit starts the upload rule
    fn folder_moved(ops, drive, old_prefix, new_prefix) -> BoxFuture<…> { … }   // default no-op
    fn folder_deleted(ops, drive, prefix) -> BoxFuture<…> { … }                  // default no-op
}
```

`br_drive::register` (called by the slice's generated `register`) refuses to
boot a host that configured no object storage: the upload **is** the library,
so a storage-less embed fails loud instead of answering an internal error on
every `RequestUpload`.

- `drive_gate` receives the **request itself**, never only an action name:
  `CreateFile { drive, path, name, media_type, size }`, `CommitUpload { file }`
  (the pending row, `created_by` included, so a shared drive can reserve the
  commit to the uploader), `ReadFile { file }`,
  `UpdateFile { file, target_drive }` (a cross-drive move names both drives),
  `DeleteFile { file }`, `MoveFolder { drive, old_prefix, new_prefix }`,
  `DeleteFolder { drive, prefix }`, `Process { file }` (every
  `ProcessFile`, the first one included),
  `CancelProcessing { file }`, `EditPage { file }`,
  `RegeneratePage { file, number }`, `RetitleFile { file }`, `ManageRulesets`, `ReadRulesets`,
  `ManageLabels`, `ReadLabels`, `SetFileLabels { file }`,
  `SetMetadata { file }`. The host answers `Gate::allowed()`
  or `Gate::blocked(<its own reason code>)` — to refuse a media type it cannot
  render, or to restrict curation to the uploader (`file.created_by`). The
  host is asked **first**, the file's state second. A refusal about a file
  the principal cannot see (its drive is not in `visible_drives`) is
  answered `FILE_NOT_FOUND` — exactly what an unknown id answers, so neither
  the existence nor the state of an invisible file is ever disclosed. A
  principal who sees the file gets the host's own code, then the state
  refusals (`FILE_PROCESSING`, `FILE_NOT_READY`, `FILE_NOT_PENDING`). A gesture addressed to a drive (`CreateFile`,
  `MoveFolder`, `DeleteFolder`) keeps the host's code, and a move toward an
  unknown drive answers the host's refusal before `DRIVE_NOT_FOUND`. The
  same decision feeds the mutation guard and the `affordances` on
  `DriveFile` (`delete`, `rename`, `move`, `retitle`, `download`, `editPage`,
  `process`, `cancelProcessing`, `setLabels`, `commit`, `setMetadata`) and on `DrivePage`
  (`editPage`, `regeneratePage`), so the front renders and never decides.
  The gate decides on the principal as the request found it: an engine
  principal's facts are loaded when the request arrives, so a host whose
  rule depends on a fact that may change concurrently (an ownership
  transfer, say) re-checks it under its own lock when that matters.
  `MoveFolder` / `DeleteFolder` ask the host about the folder first, then,
  for **every file under the prefix**, the very decision the per-file gesture
  asks — `UpdateFile { file, target_drive }` for a move, `DeleteFile { file }`
  for a delete — so a principal cannot move or
  delete through a folder a file it could not move or delete on its own. All
  or nothing: the first refusal in path order refuses the whole gesture with
  that code (the host's); a refusal about a file the
  principal cannot see (`FILE_NOT_FOUND`, above) anywhere in the folder
  answers `FOLDER_NOT_FOUND` for the whole gesture, what a prefix holding
  nothing answers — so an invisible file is neither named, nor placed, nor
  told apart from an empty folder. This holds as long as the host refuses a
  principal every file of a drive it does not see; a host that lets such a
  principal act on some files (an uploader rule, say) lets a folder gesture
  tell which case applied. The per-file decisions are in memory over the rows
  the gesture already loads: they add no statement.
- `process_on_commit` (default `true`): `CommitUpload` starts the chain of
  the `upload` rule the uploader chose at `RequestUpload` (`rulesetId`, since
  0.5.1), else of the default `upload` rule matching the file's media type, in its own
  transaction, when the host's `Process { file }` gate allows it — a file
  that will be processed is never `READY` before it is; the commit promotes
  the source (since 0.9.1), so its first job is asked of Jobs with the commit
  (see [The first step waits for the source](#the-first-step-waits-for-the-source));
  a file no rule matches is stored, `READY`, with no refusal. `false` keeps the two-gesture
  flow (commit, then `ProcessFile`). A host may decide per principal (the
  example host reads its settings).
- `record_facts(conn, facts)` is **required**: a host that does not
  implement it does not compile. Every change of a library state row reaches
  it, in the transaction of the gesture that made the change — `conn` is that
  transaction: the host inserts, never commits — and an `Err` rolls the whole
  gesture back (an `EngineError::PolicyRefused { code }` surfaces as that
  code). See [Facts handed to the host](#facts-handed-to-the-host).
- `type DriveOwner` — the host's own noun whose objects are keyed by the
  drive's id, marked `impl br_drive::DriveOwnerNoun for Its { type Object =
  ItsRow; }` (`ItsRow` the host aggregate, keyed by a UUID, that
  `create_drive` takes — so a drive's id is the key of the object the host
  declares, by construction rather than by convention; `DriveOwnerObject` is
  sealed); or
  `br_drive::NoDriveOwner` for a host with nothing to refresh. The noun is a
  type, so its name and its UUID key are checked by the compiler. Every file
  change the library stages — a file requested, committed, processed,
  failed, moved (both drives), retitled, labelled, deleted, a folder moved or
  deleted, an erase — also impacts that key, with no cause (the host's deltas
  keep speaking the host's own causes), so the host's views bound to its own
  noun recompute and republish; an object showing its drive's file counts
  stays live, and the engine's diff sends nothing when the view did not
  change. The library never calls the host: it stages an engine impact the
  host's projector already listens to. `br_drive::file_counts(conn,
  &drive_ids)` answers the files and READY files of several drives in one
  statement, served by an index; `br_drive::processing_counts(conn,
  &drive_ids)` (since 0.5.1) answers, the same way, each drive's files per
  processing state — `ProcessingCounts { pending, processing, ready, failed
  }`, `files()` their sum, a drive with no file absent from the map — so a
  host shows how many files are processing or failed without reading
  `drive.file_processing` itself. Cost: each such impact re-runs the window
  query of every live session holding a window on the host noun.
- `visible_drives` is the cohort membership of the reactive views (dimension
  `drive`, `Cohort::uuid("drive", drive_id)`): a principal sees the files of the
  drives it lists. When that answer changes, the host stages
  `cx.impact_principal_facts(principal, deps)` with a dependency inside
  `VISIBILITY_DEPS`, and every open `DriveChanged` session repopulates — a lost
  drive arrives as `Remove` deltas, a gained one as `Upsert`s.
- `admit` (since 0.6.2) is the host's caller admission, asked FIRST by every
  root of the slice — the queries (`<p>File`, `<p>DriveFiles`, `<p>Pages`,
  `<p>FileAccess`, `<p>Labels`, `<p>Rulesets`, `<p>RunnerTypes`), every
  mutation but the runner's, and the four subscriptions — before any lookup.
  `Gate::blocked(reason)` refuses the root with the reason as its
  `errors[].extensions.code`: nothing is looked up, recorded or attached, so
  the answer is byte-identical whether the id the caller named exists or not
  (without it, a refused caller met `FILE_NOT_FOUND`, `FOLDER_NOT_FOUND` or an
  empty catalogue, depending on the id). Subscriptions are refused at open —
  over `/graphql/ws` and over the gateway's `text/event-stream` leg alike —
  and no stream is attached. The default admits everyone. The gateway
  authenticates; deciding whom the host admits — a person deactivated or
  unknown in its roster, a service account on a surface meant for people, a
  person without the host's access scope — is the host's, read from its own
  data, with the same rule its own roots apply. The five runner roots
  (`<p>RunnerContext`, `<p>RunnerReport`, `<p>RunnerReportFailure`,
  `<p>RunnerRequestImageUpload`, `<p>RunnerRequestRenditionUpload`) do not
  ask it: they require
  `RUNNER_SCOPE` before any lookup (`RUNNER_SCOPE_REQUIRED` to anyone
  else), so a host refusing service accounts in `admit` keeps its runners.
- `admit_subscription` (0.6.1, deprecated since 0.6.2) is the admission the
  four subscriptions ask; its default is `admit`, so a host implements `admit`
  only. A 0.6.1 host that implemented `admit_subscription` keeps its
  subscriptions refused as before, and should move the rule to `admit`.
- `SOURCE_MAX_BYTES` (default 1 GiB) and `SOURCE_ORPHAN_AFTER` (default 24 h,
  must cover the engine's `upload_ttl`) are the `BlobPolicy` of the source kind.
  `upload_window` (default 15 min) should not be shorter than `upload_ttl`: a
  POST that lands after the deadline already released the row leaves an object
  on an orphaned blob, which the engine reaper deletes after `orphan_after`.
- `IMAGE_MAX_BYTES` (default 64 MiB) and `IMAGE_ORPHAN_AFTER` (default 24 h)
  bound the extracted images; `RENDITION_MAX_BYTES` (default 5 GiB, the AWS S3 cap on a single presigned POST) and
  `RENDITION_ORPHAN_AFTER` (default 24 h) bound the file renditions (since
  0.8.0) — a released rendition object stays in storage until the reaper
  passes that delay.
- `BULK_RESET_THRESHOLD` (default 256): `MoveFolder`, `DeleteFolder` and
  `delete_drive` run on the engine's **bulk** pipeline — one set-based
  statement for the rows, one blob release per file — and stage one caused
  impact per file up to the threshold, beyond it a projector reset (every open
  `DriveChanged` session receives a fresh `DriveReset`). So a folder or a drive
  of any size can be moved or deleted, whatever the engine's
  `impacts_per_commit`. The host registers the mutation that calls
  `delete_drive` with `register_bulk` (and answers it with `ack_bulk`).
- The two hooks run **inside** the `MoveFolder` / `DeleteFolder` transaction,
  after the bulk change, on the same `Ops`; a host that stores path prefixes
  elsewhere rewrites them there, and an `Err` rolls the whole gesture back (an
  `EngineError::PolicyRefused { code }` surfaces as that code).

## The GraphQL surface (milestone 2)

Root fields at the host prefix `<p>`; every mutation answers the engine's
`{ success }` ack or a coded refusal (`errors[].extensions.code`). Ids are
client-generated UUIDv7. The complete SDL of the slice, as the example host
renders it, is committed at
`crates/br-drive-example/src/slices/drive/schema.graphql`.

| Root | Shape |
|---|---|
| `<p>RequestUpload(fileId, driveId, path, name, mediaType, size: ByteCount, sha256, title?, rulesetId?, priority?): UploadTicket!` | `title` trimmed, 1–255 characters, one line, no control or bidirectional-override character (`INVALID_TITLE`); absent, it is the requested `name` without its extension (`report.pdf` → `report`; a name with no stem is kept whole; a collision renames the file, never its title); gate `CreateFile` (asked before the drive is looked up, so an unknown drive id is not an existence oracle) → uniqueness (` (1)`, ` (2)` before the extension) under the drive's lock → verified presigned POST pinning the exact size and SHA-256 → the file row `PENDING`. `UploadTicket { fileId, url, fields }`: the front form-POSTs the bytes to `url` with `fields`. One transaction. `mediaType` must be a `type/subtype` token pair (`INVALID_MEDIA_TYPE`; the library never interprets it). `rulesetId` (since 0.5.1) chooses the `upload` rule the commit runs, for a front that lets its user pick a processing per upload: validated as `ProcessFile` validates a named rule — after the gate and the drive — `RULESET_NOT_FOUND`, `RULESET_MISMATCH` (another trigger, or no pattern matching the media type); pinned on the pending file (`UploadRulesetChosen`, the fact after `UploadTicketIssued`). Without it nothing is pinned and the commit runs the default, as before. `priority` (since 0.9.0), 1 (lowest) to 5 (highest), is the priority the commit's chain asks Jobs for ([The chain's priority](#the-chains-priority)): `INVALID_PRIORITY` out of range, checked with the other inputs, before the gate; pinned on the pending file (`drive.file.upload_priority`, `UploadPriorityChosen { priority }`, the fact after `UploadTicketIssued` and `UploadRulesetChosen`). |
| `<p>CommitUpload(fileId): MutationAck!` | gate `CommitUpload { file }` (the pending row, its uploader included), then `FILE_NOT_PENDING`; a live storage HEAD in the pending window: `UPLOAD_NOT_LANDED` unless the object is present and is the pinned bytes (a conforming store refuses anything else at upload); then, on a host that processes on commit (`DriveHost::process_on_commit`, default `true`) and whose `Process { file }` gate allows it, the `upload` rule the uploader chose — else the default `upload` rule matching the file's media type — starts its chain **in the commit's transaction**: the file goes `PENDING` → `PROCESSING`, never `READY` first, and the commit records the chain — the rule, its `steps` snapshot, the committer's Passport — with the commit's correlation (a failure rolls all of it back). The first step's job is asked of Jobs once the engine promoted the source (since 0.8.2), and the commit promotes it itself (since 0.9.1: the engine's `promote_blob`, after the HEAD, in the commit's transaction — an object the engine then finds absent or not the pinned bytes is `UPLOAD_NOT_LANDED` too), so the job is asked in the commit itself (`UploadCommitted`, `ChainStarted`, `JobCreated`); a chain on a source a former version's commit left pending awaits the reaper's promotion ([The first step waits for the source](#the-first-step-waits-for-the-source)). No matching rule, or the gate refusing: the file is `READY` — stored only — and the commit is not refused. A chosen rule deleted since the request, or changed so it no longer carries the `upload` trigger or matches the file, stores the file `READY` too: the default never runs in the place of the rule the uploader chose. With the switch off, the file is `READY` and `ProcessFile` starts its chain. A second commit is `FILE_NOT_PENDING`. |
| `<p>ProcessFile(fileId, rulesetId?, priority?): MutationAck!` | starts processing on a host that does not process on commit — right after the commit, later, or never — and reprocesses on any host: gate `Process { file }`, then a `READY` or `FAILED` file (`FILE_NOT_READY` on a pending upload, `FILE_PROCESSING` while a chain runs). A file that never had a job runs its `upload` rule, any other its `reprocess` rule (see "Processing rules": `RULESET_NOT_FOUND`, `RULESET_MISMATCH`, `NO_RULESET_MATCHES`). Nothing is wiped: the previous results stay readable while the new run reports over them. `priority` (since 0.9.0): the priority every step's job asks Jobs for, 1 to 5 (`INVALID_PRIORITY` out of range, before anything else); absent, none is asked. Affordance `process`. |
| `<p>CancelProcessing(fileId): MutationAck!` | gate `CancelProcessing { file }`, then `FILE_NOT_PROCESSING` unless the file is `PROCESSING`; records `JobCancelSent` on the file's processing and stages `job.cancel.v2` for the running job (the live cause stays `CancelRequested { job_id }`); the file stays `PROCESSING` until Jobs' `cancelled` lands it `FAILED` `cancelled`, open to a reprocess. Asking again sends the cancel again (Jobs may drop a cancel it consumes before the job's creation). While the chain's next step is held (its last job reported done, Jobs' end not in yet — since 0.8.1) nothing runs: the held step is skipped at once (`StepSkipped`, `FAILED` `cancelled`, cause `ProcessingFailed`), the `job.cancel.v2` of the job reported done still staged. Affordance `cancelProcessing`. |
| `<p>RegeneratePage(fileId, number, comment?, rulesetId?, priority?): MutationAck!` | run the `regenerate_page` rule on one page of a `READY` file: `page` and `comment` are merged into the first step's options; `PAGE_NOT_FOUND`, `NO_RULESET_MATCHES`; `priority` as on `ProcessFile` (since 0.9.0). Affordance `regeneratePage` on the page. |
| `<p>UpdateFile(fileId, name?, path?, driveId?): MutationAck!` | rename, move, or move to another drive of the same host; both drives are locked before the sibling check, so a concurrent collision answers `NAME_TAKEN`, never a database error; `NOTHING_TO_CHANGE` when nothing differs. |
| `<p>RetitleFile(fileId, title): MutationAck!` | gate `RetitleFile { file }` (affordance `retitle`); changes the title and nothing else — never the name, the path, the drive or the state, and `UpdateFile` never touches the title; `INVALID_TITLE`, `NOTHING_TO_CHANGE` for the same title; the host's rule sees the row (a host may allow a retitle where it refuses a rename). |
| `<p>DeleteFile(fileId): MutationAck!` | cascade; the source, image and rendition blobs are released in the same transaction. |
| `<p>MoveFolder(driveId, oldPrefix, newPrefix): MutationAck!` | gate `MoveFolder`, then the `move` decision of every file under the prefix (all or nothing: the first refusal's code; `FOLDER_NOT_FOUND` for a file the caller cannot see); bulk pipeline: one `UPDATE` on the prefix (the rows are locked first), then `folder_moved`; `FOLDER_NOT_FOUND`, `FOLDER_INTO_ITSELF`, `NAME_TAKEN` (refused as a whole), `INVALID_PATH` for the root or a rebased path over 1024 bytes. |
| `<p>DeleteFolder(driveId, prefix): MutationAck!` | gate `DeleteFolder`, then the `delete` decision of every file under the prefix (same all-or-nothing rule); bulk pipeline: one `DELETE` for every file under the prefix, the release of every source, image and rendition blob of those files, then `folder_deleted`. |
| `<p>File(fileId): DriveFile` | the file as the caller sees it, or `null`. |
| `<p>DriveFiles(driveId): [DriveFile!]!` | the drive's files as the caller sees them (the tree is a path prefix; empty folders do not exist); `WINDOW_TOO_LARGE` for a drive holding more files than the engine's `window_capacity` (below). |
| `<p>Pages(fileId): [DrivePage!]!` | the file's rendition, page by page (milestone 3); empty when the caller cannot read the file. |
| `<p>Rulesets: [DriveRuleset!]!`, `<p>CreateRuleset(…)`, `<p>UpdateRuleset(…)`, `<p>DeleteRuleset(id)` | the host's processing rules (milestone 4, "Processing rules" below). |
| `<p>Labels: [DriveLabel!]!` | the host's label catalogue: `DriveLabel { id, name, color, description, createdAt, updatedAt }` in id order (UUIDv7: creation order); gated by the host's `ReadLabels` — a refused principal (a runner, typically) gets an empty list and an empty live window, exactly as `ReadRulesets` does for the rules; both live windows repopulate when the principal's facts change, so gaining or losing the gate shows at once (the creator's id stays on the row, off the wire). |
| `<p>CreateLabel(id, name, color, description?)`, `<p>UpdateLabel(id, name?, color?, description?)`, `<p>DeleteLabel(id): MutationAck!` | gate `ManageLabels`; `name` trimmed, 1–100 characters, unique per host case-insensitive (`LABEL_NAME_TAKEN`); `color` `#rrggbb` lowercase hex (an uppercase input is lowercased; anything else `INVALID_LABEL`); `description` defaults to `""`, at most 1 KiB; the name check and the write are serialized, so two concurrent saves of one name answer exactly one `LABEL_NAME_TAKEN`; `NOTHING_TO_CHANGE` on an unchanged update. `DeleteLabel` runs on the bulk pipeline: it detaches the label from every file it was on — `LabelsChanged { detached }` per file up to `BULK_RESET_THRESHOLD`, a `DriveFiles` reset beyond — so a label on any number of files can go. |
| `<p>SetFileLabels(fileId, labelIds): MutationAck!` | gate `SetFileLabels { file }`; the target set, idempotent — the same set is `NOTHING_TO_CHANGE`, an unknown id `LABEL_NOT_FOUND`; `labelIds` on `DriveFile` follows (`LabelsChanged`), and a file keeps its labels across the host's drives. |
| `<p>FileAccess(fileId, name: String): String` | a short-lived presigned GET on the source (attachment); `null` when the caller cannot see the file, a coded refusal when the `download` affordance is denied (the host's code first, then `FILE_NOT_READY` before the commit), and `null` before the engine promoted the source (a verified blob is never downloadable in the pending window; the commit promotes it since 0.9.1, so this is `null` only for a source a former version's commit left to the reaper; the `SourceAvailable` cause says when to retry). With `name`, a presigned GET on that extracted image (inline; `null` for an unknown name and until the object landed). |
| `<p>RenditionAccess(fileId, name): String` | a short-lived presigned GET (attachment) on the file rendition of that name (since 0.8.0); the same gate as `FileAccess`: `null` when the caller cannot see the file, for an unknown name, and until the object landed; a coded refusal when the `download` affordance is denied. |
| `<p>DriveChanged(driveId): DriveDelta!` | the file list: the engine snapshot on connect (`DriveReset` of `DriveFile`s), then `DriveUpsert` / `DriveRemove` on the contiguous revision. |
| `<p>LabelsChanged: DriveDelta!` | the label catalogue live: a `DriveReset` of `DriveLabel`s, then an upsert (`Created`, `Updated`) or a remove per label. |
| `<p>RulesetsChanged: DriveDelta!` | the rule table live, for the manager's screen: an upsert per save with `Saved { unknown_runner_types }` as its cause (the same warning the save answers), a remove per delete. |
| `<p>FilePages(fileId): DriveDelta!` | one file's rendition (milestone 3): a `DriveReset` with every `DrivePage` of the file, then a `DriveUpsert` / `DriveRemove` per page; gated on `ReadFile` for the file's drive, so a caller who cannot read the file gets an empty window and a caller who loses the drive gets one `DriveRemove` per page. |

**Admission (since 0.6.2; subscriptions since 0.6.1).** Every root above but
the runner's first asks the host's `DriveHost::admit`: a principal it refuses
gets the gate's code at the root, whatever id it named, and a subscription no
stream (the `DriveHost` seam, above).

**Window capacity (engine 0.4.0).** Every list above is an engine window
bounded by `EngineConfig::window_capacity` (default 10,000 keys): a list
query (`<p>DriveFiles`, `<p>Pages`, `<p>Labels`, `<p>Rulesets`,
`<p>RunnerTypes`) or a new subscription (`<p>DriveChanged`,
`<p>FilePages`, `<p>LabelsChanged`, `<p>RulesetsChanged`) whose window holds
more is refused `WINDOW_TOO_LARGE` before any row is read — each populate
binds the engine's ceiling as its `LIMIT`, so the refusal reads one key past
the capacity, never the whole drive. A session already live is never ended
for its size (the engine logs and counts it). A file of such a drive still
reads (`<p>File`) and downloads (`<p>FileAccess`) by its one row. The lists
take no paging argument: a host whose drives outgrow the default raises
`EngineConfig::with_window_capacity`.

`DriveFile`: `id`, `driveId`, `path` (normalized, `""` = root), `name`,
`title` (the human-facing title, independent of the name),
`mediaType`, `sizeBytes` (`ByteCount`, a 64-bit JSON number —
GraphQL `Int` is 32-bit), `sha256` (hex), `processingState`
(`PENDING | PROCESSING | READY | FAILED`), `processingError`, `metadata`
(JSON), `summary`, `pageCount`, `estimatedTokens`, `images[] { name,
mediaType, sizeBytes, page }`, `renditions[] { name, kind, mediaType,
sizeBytes, landedAt }` (the landed file renditions, by name; no bytes, no
URL — since 0.8.0), `labelIds` (computed, by label name), `rulesetId`, `steps[] { runnerType, options }`
(the snapshot the last chain ran), `progress { stepIndex, stepCount,
runnerType, plan, currentIndex, currentLabel, at }` (non-null only while
`PROCESSING`), `createdBy`, `createdAt`, `updatedAt`, `affordances` (`delete`,
`rename`, `move`, `retitle`, `download`, `editPage`, `process`, `cancelProcessing`, `setLabels` — `download` is denied
`FILE_NOT_READY` until the commit, `editPage` until the file is `READY` and
`FILE_PROCESSING` while a chain runs; `process` needs `READY` or `FAILED`;
`cancelProcessing` needs `PROCESSING`, `FILE_NOT_PROCESSING` otherwise).
`processingState`, `processingError` and `progress` are computed, never
stored: see "Processing rules".
The pages are
**not** on the file: `DrivePage { fileId, number, markdown, origin, updatedBy,
updatedAt, affordances { editPage } }` has its own projector, keyed by
`(fileId, number)`, its own query root and its own subscription, so a page
edit or a 300-page report never rewrites or re-emits the file row.

`DriveDelta` is the engine's delta union over `DriveView = DriveFile |
DrivePage | DriveLabel | DriveRuleset`: `DriveReset { revision, views }`, `DriveUpsert { revision, view,
cause }`, `DriveRemove { revision, projector, key, cause }` (`projector` is
`drive_files` or `drive_pages`; a page key is `{ fileId, number }`), plus the
lane notices. `cause` is one of the library's file causes (`UploadRequested`,
`UploadCommitted`, `UploadAbandoned`, `SourceAvailable`, `Renamed`, `Retitled`, `Moved {
from_drive }`, `FolderMoved`,
`MetadataChanged`, `ImageRequested { name }`, `ImageAvailable { name }`,
`ImagesDropped { names }`, `RenditionRequested { name }`,
`RenditionAvailable { name }` (0.8.0), `ReportStored { job_id, done }`,
`ProcessingStarted { job_id, step }`, `ProgressChanged`,
`ProcessingFinished`, `ProcessingFailed { reason }`, `CancelRequested { job_id }`, `LabelsChanged {
detached }`, `Erased`, `Deleted`, `FolderDeleted`, `DriveDeleted`), page
causes (`Reported { job_id, origin
}`, `Edited`), label causes (`Created`, `Updated`, `Deleted`) or rule causes
(`Saved { unknown_runner_types }`, `Deleted`) on a delta the engine attributes
to an impact; a key that
**enters or leaves** a live session's window (a created or deleted file, a
page the runner reports for the first time, a drive gained or lost) is
delivered by the engine's window repopulation and carries no cause in engine
0.3.0 (past the engine's reset threshold the entering keys arrive as one
`DriveReset`).

Abandoned uploads: `RequestUpload` schedules an `upload-deadline` reaction at
`now + upload_window`; a file whose upload is still not confirmed then
(`committed_at` unset, so `PENDING`) is deleted (its blob is
released and the engine reaper removes the object). A file whose object landed
but was never committed is deleted the same way.

Paths: `/`-separated segments, no leading or trailing slash (both are
normalized away), no empty, `.` or `..` segment, no segment with leading or
trailing whitespace, no control character or backslash, segment ≤ 255 bytes,
whole path ≤ 1024 bytes, `""` is the root. Names obey the segment rules and
carry no `/`. Comparison is byte-wise: case-sensitive, no Unicode
normalization. Anything else is `INVALID_PATH` / `INVALID_NAME`.

## The runner contract (milestone 3)

A runner is a `Passport::Service` whose `scopes` claim carries the host's
`DriveHost::RUNNER_SCOPE` (e.g. `workspace:runner`); a human, or a service
without that scope, is refused every runner root with `RUNNER_SCOPE_REQUIRED`.
A runner sees nothing through the drive views and subscriptions — the host
keeps service principals out of `visible_drives` — and reads and writes one
file at a time through five roots at the host prefix, every one of them
gated on the file's active job (`JOB_NOT_ACTIVE`), reaching the host over the
gateway URL it already knows. The library is content-blind: it stores what the
runner reports and never interprets a media type.

| Root | Shape |
|---|---|
| `<p>RunnerContext(fileId, jobId): RunnerContext!` | `{ fileId, mediaType, name, pageCount, summary, pages[] { number, markdown, origin, updatedAt }, images[], renditions[] { name, kind, mediaType, sizeBytes, url }, sourceUrl }` — a **fresh** presigned GET on the source (inline) at every call, plus the current markdown rendition read directly by file id, so an indexer or a page-regeneration runner reads the pages, not the source; and the landed file renditions, each with a **fresh** presigned GET (inline) at every call, so a later step of the chain reads what an earlier one produced (since 0.8.0; read behind their own gate after the snapshot — a rendition replaced while it is presigned is re-read and its current object signed, never left out). `FILE_NOT_FOUND` for an unknown file, `JOB_NOT_ACTIVE` for any job but the file's active one. A job is asked of Jobs only once the engine promoted the file's source (since 0.8.2), so the first call is served; `SOURCE_NOT_AVAILABLE` remains a defensive refusal for a source the engine cannot serve (a source row with no promoted object), never the normal path. The file, its pages and its image names are read in one read-only snapshot behind the runner source gate (`Query::behind`). |
| `<p>RunnerRequestImageUpload(fileId, jobId, name, mediaType, size: ByteCount, sha256): UploadTicket!` | a verified presigned POST for a `drive_image` blob (the runner hashes first; `FILE_TOO_LARGE` past `DriveHost::IMAGE_MAX_BYTES`) and the `file_image` row, unique per file by name. An existing name is **replaced only when the new object lands**: until then the old image stays readable and a failed replacement upload changes nothing; when it lands, the row swaps and the old object is released in the same transaction. A re-request for a name whose upload is still in flight is refused with `IMAGE_UPLOAD_PENDING` (the first ticket stands, one blob per request — the same posture as the source's `KEY_REUSED`); past the host's `upload_window` a re-request replaces the abandoned blob. |
| `<p>RunnerRequestRenditionUpload(fileId, jobId, name, kind, mediaType, size: ByteCount, sha256): UploadTicket!` | since 0.8.0: a verified presigned POST for a `drive_rendition` blob (`FILE_TOO_LARGE` past `DriveHost::RENDITION_MAX_BYTES`, 5 GiB by default — a single presigned POST is capped at 5 GB on AWS S3) and the `file_rendition` row, unique per file by name. Same posture as an image: an existing name is **replaced only when the new object lands** (its old object and kind stay current until then, a failed upload changes nothing, the old object is released in the landing's transaction), and a re-request while an upload is in flight is `RENDITION_UPLOAD_PENDING`. `INVALID_RENDITION_NAME`, `INVALID_RENDITION_KIND`. See [File renditions](#file-renditions). |
| `<p>RunnerReport(fileId, jobId, pages: [ReportedPageInput!], origin: PageOrigin, summary, pageCount, estimatedTokens, done): MutationAck!` | pages in one or several batches of at most `MAX_REPORT_PAGES` (512, `BATCH_TOO_LARGE`), **upserted by number** (a replayed batch changes nothing; a number twice in one batch is `INVALID_PAGE`) — except that the run of an `upload` or `reprocess` chain never overwrites a page whose origin is `EDITED` (a person's correction is kept; a `regenerate_page` run does overwrite it); each page written reaches `<p>FilePages` on its own key (`Reported { job_id, origin }`) and the file row is touched only by the indexer's triple. `origin` `RUNNER` (default) or `REGENERATED` — on a regenerated page the images of that page that its new markdown no longer references (matched on the whole name, `![…](p001-img01.png)`, never as a substring) are dropped and released (`ImagesDropped { names }` on the file); `summary` and `pageCount` are the indexer's pair and move together, `estimatedTokens` is optional and only rides along with them (`INDEXER_FIELDS_TOGETHER` otherwise, `INVALID_INDEXER_VALUE` when negative; an indexing without an estimate clears a previous one; `ReportStored { job_id, done }` on the file when any of the three changes); an empty report is `NOTHING_TO_CHANGE` unless `done`; `done: true` ends the job in the report's transaction — the chain moves on and `job.finish.v2` is staged (see "Processing rules"); a replayed final report meets a job that no longer runs (`JOB_NOT_ACTIVE`). |
| `<p>RunnerReportFailure(fileId, jobId, reasonCode, message?): MutationAck!` | the runner declares its job failed: the same runner-scope and running-job checks as a report; `reasonCode` is a code, `[a-z][a-z0-9_]*` up to 128 bytes, `message` free text up to 4 KiB (`INVALID_FAILURE_REASON` otherwise). The job ends there: the file is `FAILED` with `reasonCode` as its `processingError` (`ProcessingFailed { reason }`), `job.fail.v2` is staged with `"{reasonCode}: {message}"` as its note, and what the run reported so far stays readable. |

The job. Every runner root validates `jobId` against the file's running job —
the file's last job while the file is `PROCESSING`, unless that job was
reported done and the chain's next step waits for Jobs to end it
(`JOB_NOT_ACTIVE` for any other job, for a file that never landed, and for a
file that is not `PROCESSING`). The runner declares the end of its job
through the host, never only to Jobs: `done: true` on the report ends it
(`integration.cmd.jobs.job.finish.v2 { job_id }` is staged in the same
transaction; the chain ends there past its last step, and its next step is
created once Jobs ended the job — see the chain below),
`<p>RunnerReportFailure` fails it (`job.fail.v2 { job_id, note }`). Jobs'
`completed` then confirms a job the runner already ended — and hands the
chain on to its next step.
A job ends once: any call about it afterwards — a replayed final report, a
failure declared after the end — answers `JOB_NOT_ACTIVE` and changes
nothing. **A runner that retries its final report after a lost ack must take
`JOB_NOT_ACTIVE` as success**: the first report landed and ended the job.

Job config (what `job.create` carries, so a runner can be written against
it): `host` (the host service name), `file_id`, `job_id`, `context_root`
(`<p>RunnerContext`), `image_upload_root` (`<p>RunnerRequestImageUpload`),
`rendition_upload_root` (`<p>RunnerRequestRenditionUpload`, since 0.8.0),
`report_root` (`<p>RunnerReport`), `failure_root`
(`<p>RunnerReportFailure`), `step` (the index in the rule), `options`
(the ruleset step's options; `options.page` and `options.comment` on a page
regeneration). The config never carries a presigned URL — the runner mints one
through `RunnerContext` when it needs it.

Image naming: `p{page:03}-img{n:02}.{ext}` — page-scoped, unique per file,
`ext` 1–8 lowercase alphanumerics, `n` starting at `01` (e.g. `p003-img01.png`).
The widths are minimums: page 1000 is `p1000-…`, the hundredth image of a page
is `…-img100.…`, and a number is never padded wider than it needs
(`p0003-img01.png` is refused), so every image has exactly one name. Anything
else is `INVALID_IMAGE_NAME`. The markdown references images by that
name, never by URL; the front resolves a name to a presigned GET with
`<p>FileAccess(fileId, name)` (inline disposition; `null` for a caller who
cannot read the file, for an unknown name, and until the object landed). The
image's page is derived from its name.

### File renditions

"Rendition" follows CMIS: an alternate representation of a document's content,
with a stream, a media type, a length and a kind. A file has two sorts:

- its **markdown rendition** — the pages a runner reports, kept in the
  database (`drive.file_page`) because people edit them page by page;
- its **file renditions** (since 0.8.0) — binary files a runner derives from
  the source and hands back (a database dump converted into an analytic
  `.duckdb` file, later a Parquet export or a PDF), each an object of the
  host's storage (`drive_rendition` blob kind) beside the source, one row of
  `drive.file_rendition` per name.

The library stays content-blind: it stores the bytes and their metadata and
never reads them. A rendition's `name` is `[a-z0-9][a-z0-9._-]*`, 1–64 bytes
(`base.duckdb`), unique per file; its `kind` is a code the host and its runners
agree on, `[a-z][a-z0-9_]*` up to 32 bytes (`duckdb`). A runner hands one back
with `<p>RunnerRequestRenditionUpload` during its job, then posts the bytes to
the ticket; the rendition becomes readable when its object lands. A later step
of the chain reads it through `RunnerContext.renditions[].url`, a reader
through `<p>RenditionAccess(fileId, name)`; `DriveFile.renditions[]` lists the
landed ones.

Lifecycle:

- **replaced by name, only when the new object lands** — the image posture: the
  old object (and its kind) stays readable until then, a failed upload changes
  nothing, the old object is released in the landing's transaction;
- **never dropped at the chain's conclusion** — unlike an image, a rendition is
  not tied to a page: a file whose run reports zero pages keeps its renditions,
  and so does a reprocess until it replaces them by name;
- **gone with its file** — deleted with the file, its folder or its drive (from
  a mutation or a reaction), and by an erase in `Delete` mode. Every one of
  those paths releases the rendition objects explicitly in its own transaction
  (the row's `ON DELETE CASCADE` is invisible to the engine's blob
  accounting); the engine's reaper then deletes them from storage past
  `RENDITION_ORPHAN_AFTER` (an erase purges them at once).

Each change is a fact of its file: `RenditionUploadTicketIssued`,
`RenditionAvailable` (first landing), `RenditionReplaced` (a replacement
landed); the release with the file is carried by the file's last fact
(`Deleted`, `FolderDeleted`, `DriveDeleted`). The source is kept after a
conversion, so a reprocess can rebuild every rendition.

Everything else a runner has to say — start, plan, steps, logs, presence,
cancel — goes to the Jobs service over its NATS runner transport, never to
the host. Should a runner crash without a word, Jobs' own `failed` (its run
backstops) lands the file `FAILED`.

Pages and images on the read side: `<p>Pages(fileId)` and the
`<p>FilePages(fileId)` subscription carry the rendition; `DriveFile` keeps
`summary`, `pageCount`, `estimatedTokens` and `images[]` (names and facts, no
bytes). A user edits a page of a `READY` file with `<p>EditPage(fileId,
number, markdown)` (origin `EDITED`, `PAGE_NOT_FOUND` for a page the runner
never reported; affordance `editPage` on the page) — one `DriveUpsert` on the
page, nothing on the file. Deleting a file (per row, per folder or with its
drive) drops its pages, images and file renditions and releases every image
and rendition object with the source in the same transaction; the File aggregate never loads its rendition,
so a rename, a metadata write or a folder gesture costs
the same on a 3-page file and on a 3000-page one.

## Processing rules (milestone 4)

Rulesets are per host service, declared at runtime by its managers, never
known to the front or the library by name. The table is empty at boot: until a
manager declares a rule, `<p>ProcessFile` has nothing to run and a commit only stores the file. A rule
says "when *trigger* happens on a file whose media type matches *mediaTypes*,
run *steps* in order" — a list, never a graph.

| Root | Shape |
|---|---|
| `<p>Rulesets: [DriveRuleset!]!` | `{ id, name, trigger, mediaTypes, steps[] { runnerType, options }, isDefault, createdBy, createdAt, updatedAt }`; empty for a caller the host's `ReadRulesets` gate refuses. |
| `<p>CreateRuleset(id, name, trigger: Trigger!, mediaTypes: [String!]!, steps: [RulesetStepInput!]!, isDefault): RulesetSaved!` | gate `ManageRulesets`; `trigger` `UPLOAD \| REPROCESS \| REGENERATE_PAGE`; `mediaTypes` are `type/subtype`, `type/*` or `*` (lowercased, `INVALID_MEDIA_TYPE`); `name` unique per host, case-insensitive (`RULESET_NAME_TAKEN`); 1–32 steps of `{ runnerType, options? }` (`INVALID_RULESET`). One default per (trigger, media-type pattern): a second default whose patterns overlap an existing default's is `DEFAULT_ALREADY_SET` (`*` is its own bucket). Answers `{ id, unknownRunnerTypes }`: the steps' runner types the local catalogue copy does not know as `ACTIVE` (absent or `DEPRECATED`), sorted, once each — a warning only, the rule is saved. Jobs alone judges a runner type, when the step's job is created (below). |
| `<p>UpdateRuleset(id, name?, mediaTypes?, steps?, isDefault?): RulesetSaved!` | same rules and the same warning; `NOTHING_TO_CHANGE` when nothing differs; the trigger is immutable. |
| `<p>RunnerTypes: [DriveRunnerType!]!` | the whole local copy of Jobs' runner-type catalogue, read through the closed `DriveRunnerTypes` view — every type the watch last saw, not only the ones the rules name — for a rule-editing screen: `{ runnerType, lifecycle: ACTIVE \| DEPRECATED, seenAt }` in name order (`seenAt` is when the watch last wrote the entry). Gated by the host's `ReadRulesets`, the gate of `<p>Rulesets`: a principal it refuses gets an empty list. Empty on a host that does not run the catalogue watch. A plain read, not a live window: the watch writes outside the engine's pipelines and stages no impact. |
| `<p>DeleteRuleset(id): MutationAck!` | `RULESET_NOT_FOUND`; files keep the `rulesetId` and the `steps` snapshot of a deleted rule. |

Matching: the given `rulesetId` must exist (`RULESET_NOT_FOUND`) and carry
the gesture's trigger and a pattern matching the file's media type
(`RULESET_MISMATCH`); without an id the default of that trigger wins by
precedence exact > `type/*` > `*`. A commit runs the `upload` rule the
uploader chose at `RequestUpload`, else the default `upload` rule matching
the file (no refusal when none matches — nor when the chosen rule is gone),
unless the host turned `process_on_commit` off; the chosen rule is only the
commit's: a later `ProcessFile` resolves its own. `ProcessFile`
runs the `upload` trigger on a file that never had a job, the `reprocess`
trigger on any other, and resolves in this order: the given rule (carrying
that trigger), else the default of that trigger, else — for a reprocess — the
file's own `steps` snapshot (a replay of what last ran, so a failed upload
chain can be retried without a second rule), else `NO_RULESET_MATCHES` and
the file is left as it is. The first processing uses the `upload` rules
whenever it happens, right after the commit or long after: the rules a host
declares for "a new file" keep applying to a file stored and processed later.
`RegeneratePage` takes the given rule, else the default `regenerate_page`
rule, else `NO_RULESET_MATCHES` (a regeneration cannot be inferred from an
upload snapshot). A rule never applies retroactively, and a rule edited or
deleted while a chain runs never reaches that chain: the File keeps a `steps`
snapshot taken when the rule fired.

### The first step waits for the source

The engine serves no download URL for a verified source until it has
verified the landed object and promoted its row (`pending` → `uploaded`). A
job created before that would hand its runner a file it cannot read. So since
0.8.2 a chain's first step is asked of Jobs **only once the source is
promoted**.

Since 0.9.1 the commit promotes the source itself: after its storage HEAD,
`<p>CommitUpload` calls the engine's `promote_blob` (engine 0.5) in its own
transaction, where the source's post-upload policy runs (`SourceAvailable`,
the `source-promoted` self-command). A chain the commit starts — and any
later gesture — finds the source promoted and asks Jobs for its first step
in that transaction: the first Job starts with the commit, not at the
engine reaper's next sweep (once per reaper interval —
`EngineConfig::with_blob_reaper_interval`, 60 s by default). A source the
reaper promoted first (`AlreadyUploaded`) changes nothing. An object the
engine then finds absent or not the pinned bytes refuses the commit
`UPLOAD_NOT_LANDED`, as the HEAD does, and rolls the attempt back.

The reaper remains the fallback, for a source a commit of 0.9.0 or earlier
left pending (an upgrade, a mixed rollout):

- a gesture that starts a chain — the commit on a host that processes on
  commit, `<p>ProcessFile`, `<p>RegeneratePage` — decides everything at once,
  as before: the rule (the commit's choice rules are unchanged: decided at
  the commit, a rule deleted or edited afterwards never reaches the chain,
  which runs the `steps` snapshot), the chain's Passport, the file
  `PROCESSING`, `ChainStarted`. On a source already promoted (or one the
  engine holds no pending row for) the first step's `job.create` is staged in
  that transaction, as before. On a source **still pending** the step's job
  id is minted and the step **awaits the promotion**
  (`drive.file_processing.awaiting_source`; `SourceAwaited { step_index,
  runner_type, job_id }`), with `ProcessingStarted { job_id, step: 0 }` on
  the file's views;
- while it awaits, the file is `PROCESSING`: `progress` names step 0,
  nothing run yet (`plan` empty); `lastJob` is the minted job, whose
  `events` carry `{ "kind": "awaiting_source" }` (`FileJob::awaiting_source()`);
  `FileRow::active_job()` is `None` — nothing runs, the minted id answers
  `JOB_NOT_ACTIVE` to a runner; `<p>ProcessFile` is `FILE_PROCESSING`;
  `<p>FileAccess` is `null` (the engine's rule);
- the source's post-upload policy (the promotion's transaction) commands the
  library's `source-promoted` self-command (durable
  `{SERVICE}-drive-source-promoted`); its reaction locks the file — a gesture
  still deciding on it is waited for — and, when the step still awaits,
  stages the `job.create.v3` with the minted id, the chain's Passport and its
  initiator (`JobCreated`; `ProgressChanged` on the file's views). The
  runner's first `<p>RunnerContext` call then serves the source. A
  redelivered promotion, or one for a file with nothing awaiting, changes
  nothing;
- a user's `<p>CancelProcessing` or the host's `freeze_drive` while the step
  awaits drops it **at once** (`AwaitedStepDropped { step_index,
  runner_type, job_id, reason_code: "cancelled" }`, the file `FAILED`
  `cancelled`), and sends Jobs nothing — it never heard of the step; a
  `DeleteFile` deletes the file and its processing, and the promotion later
  finds nothing to start. An initiator erased meanwhile leaves no Passport:
  the promotion drops the step `passport_missing` (`AwaitedStepDropped`), as
  a next step would be abandoned;
- a host whose `record_facts` refuses the step's `JobCreated` now refuses it
  in the promotion's reaction, not in the gesture: the reaction is retried,
  and the file stays `PROCESSING` until a user cancels it.

The chain, one step at a time, in the library's own transactions:

1. a step is a **job**: the library mints a UUIDv7 `job_id`, makes it the
   file's running job in the file's processing (`drive.file_processing`: the
   job, its chain step, the gesture that started its chain, its initiator —
   `ChainStarted` then `JobCreated` for the first step, `JobCreated` for the
   next ones) and stages
   `integration.cmd.jobs.job.create.v3` through the engine outbox in the same
   transaction: `producer`, `source_bc` and `config.host` are the host
   service, `source_entity_id` is the file (so Jobs enforces one live job per
   file; `RequestUpload` refuses a file id that is not a UUIDv7 with
   `INVALID_FILE_ID`, since Jobs would refuse every job of it), `passport`
   the chain's Passport (below), `triggered_by` the Passport's own user —
   Jobs refuses any other (`passport_user_mismatch`) — named by the
   initiator's `DriveHost::display_name` when the initiator is that user
   (trimmed, blank as anonymous, cut at 512 characters), and nobody under a
   service Passport; `priority` the chain's ([The chain's priority](#the-chains-priority), since 0.9.0); `payload`, `mode`, `initial_job_id`,
   `caller_address` and the `acting_*` pair are not set; and **no `parent_job_id`**: the
   chain is a host-side sequence correlated by the file id, and every step is
   owned by the host (Jobs refuses a terminal parent, and a live one would
   make the step the parent runner's work);
2. **the runner ends the job**, through the host: its final report
   (`done: true`) records the job's end, `reported_done`, stages
   `job.finish.v2` and, in the same transaction, past the last step ends the
   chain (`READY`, `ProcessingFinished`); before it, it **holds** the next
   step (4, below); its
   declared failure (`<p>RunnerReportFailure`) records the end
   `reported_failed` with its reason, lands the file `FAILED` with that code (`ProcessingFailed {
   reason }`) and stages `job.fail.v2`. A refusal of that `job.finish` by Jobs
   (a job it had already cancelled or failed) changes nothing: the file stays
   as the runner reported it, and Jobs' own terminal fact is recorded as
   `JobFactIgnored` (`job_already_ended`): the job had already ended;
3. the eight `integration.evt.jobs.job.*.v1` facts are consumed on eight
   durables named `{service}-drive-job-…` (every durable the library binds,
   the `upload-deadline` and `image-landed` ones included, is namespaced by
   `DriveHost::SERVICE`, so N hosts on one cluster never share a consumer).
   Each fact is handled after its job's file row is locked, then the file's
   processing row; a fact about a job no file holds (a deleted file, a job
   the library never created) is acknowledged and not recorded — there is no
   processing to record it on. **Every other fact received is recorded**, as
   a fact of the file's processing. Only the file's **running** job — its
   last one, not ended — moves the file: `plan_declared` sets the plan
   (`JobPlanDeclared`; `progress.plan`) and `step_started` the latest step
   (`JobStepStarted`; the latest start by instant, then index, is
   `progress.currentIndex / currentLabel / at`, whatever the arrival order);
   `ProgressChanged` only when the progress moved, and never on the host
   object: progress changes no count. `creation_rejected` / `failed` end the
   job with the reason code and land it `FAILED` (`ProcessingFailed {
   reason }`), `cancelled` lands it `FAILED` `cancelled` — the safety net for
   a runner that crashed, a user's cancel, a job Jobs refused. A job ends
   once: an end arriving after the first (Jobs' facts ride separate
   durables, and the runner's end is written before Jobs hears of it), a
   progress fact of a job that no longer runs or one already known (a
   redelivery), and any fact about an **earlier** job of the file are
   recorded as `JobFactIgnored { job_id, received, why }` (`why`:
   `job_already_ended`, `already_known`, `not_the_current_job`) and change
   nothing. Jobs' `queued`, `started` and `completed` of the file's last job
   are recorded as themselves (`JobQueued`, `JobStarted`, `JobCompleted`) and
   move nothing a reader sees — `completed` only confirms the library's own
   `job.finish` — except the hand-off below;
4. **the hand-off to the next step waits for Jobs** (since 0.8.1). Jobs
   holds one live job per file and consumes `job.finish` and `job.create` on
   separate durables, in no order: a next step's `job.create` staged beside
   the previous step's `job.finish` could be judged first and refused
   `duplicate_active_entity`, failing a chain that did nothing wrong. So the
   final report of a step that has a next one only **decides** it: the step,
   its runner type and the chain's Passport (below) are settled, the next
   job's id is minted and held on the file's processing
   (`drive.file_processing.next_job_id`; `JobReportedDone` then
   `NextStepHeld { step_index, runner_type, job_id, after_job_id }`), and the
   file stays `PROCESSING` — `progress` names the next step, nothing run yet;
   the job reported done answers `JOB_NOT_ACTIVE` to its runner, and its
   late progress facts are ignored (`job_already_ended`). Jobs' end of that
   job — its `completed`, or a `failed` / `cancelled` / `creation_rejected` it
   settled before the `job.finish` reached it, recorded as `JobFactIgnored`
   (`job_already_ended`): the report was the job's end — frees the file in
   Jobs, and **in that fact's transaction** the held step's `job.create.v3`
   is staged with the minted id and the step becomes the file's running job,
   exactly as at a chain's start (`JobCreated`, `ProcessingStarted`). A
   redelivered end finds the step already created — the fact is about an
   earlier job of the file (`not_the_current_job`) — and Jobs is idempotent
   on a job id: the step is created once. A file waits there only as long as
   Jobs takes to answer a `job.finish`;
5. a user's cancel that crossed a step's final report (the cancel was still
   on its way to Jobs when the report landed) stops the chain there: the next
   step is skipped — never launched, no job created for it — and recorded as
   `StepSkipped { step_index, runner_type, after_job_id }`; the file lands
   `FAILED` `cancelled` with the ended job as its last one. A cancel that
   arrives while the next step is held skips it **at once** the same way —
   nothing runs, and a Jobs end lost on its way must not strand the file;
   `<p>CancelProcessing` still stages `job.cancel.v2` for the job reported
   done (harmless on a settled job) and Jobs' later end of it only
   confirms. A cancel that crossed the
   **last** step's final report has nothing left to stop: the work is done
   and the file is `READY`; Jobs' `cancelled`, if it comes, changes nothing.

### The chain's Passport

Jobs (`svc-jobs` ≥ 0.6) refuses a root job created without a Passport
(`creation_rejected` `passport_required`), and the runner acts **as the
person who started the processing** — under their scopes, knowing whether
they are a super user — never as the host service. So a chain acts under
the Passport of its initiator:

- the three gestures that start a chain — the commit that starts the
  `upload` rule (`<p>CommitUpload` on a host that processes on commit),
  `<p>ProcessFile` (`upload` or `reprocess`) and `<p>RegeneratePage` — take
  it from the gesture's principal, `Principal::passport()`. A host's
  principal must therefore answer the caller's own Passport, as the gateway
  forwarded it (`X-Passport`), not one it built: the library forwards it to
  Jobs as it is. A service account starting a chain gives its own service
  Passport, and the jobs then name nobody in `triggered_by`. Every chain
  starts from one of these three gestures: the library starts none on its
  own, so it never falls back to the host service's Passport;
- it is kept with the running processing (`drive.file_processing.passport`,
  JSONB), written in the transaction that starts the chain, and every step's
  `job.create.v3` carries it — the first one, and each next one, read back
  when the previous step's final report holds it (above) and again when
  Jobs' end of that step's job creates it;
- it is set back to `NULL` in the transaction of **every end** of the
  processing — `READY`, a runner's declared failure, Jobs' `failed`,
  `cancelled` or `creation_rejected`, a cancel crossing a final report, a
  drive frozen — and goes with the row when the file or its drive is
  deleted. It exists only while the file is `PROCESSING` (a check constraint
  holds it). A retry by Jobs needs nothing from the library: Jobs keeps its
  own copy with the job;
- it is a **snapshot** taken when the chain starts: its scopes, its active
  flag and its super-user flag are frozen for every later step. Deactivating
  the initiator or revoking a scope does not stop a running chain — its next
  steps still act under the stored Passport; only an erase of the initiator
  (or of the impersonator of their session) takes it off the chain;
- when the next step is due — at the previous step's final report, and
  again when Jobs' end of that step's job releases it — and the stored
  Passport is missing — a chain started before 0.7.0, an initiator erased
  while it ran — or no longer reads as a Passport, the step is never sent: the chain stops there, recorded
  as `StepAbandoned { step_index, runner_type, after_job_id, reason_code }`,
  and the file lands `FAILED` `passport_missing` or `passport_unreadable`
  (`ProcessingFailed { reason }`), open to a reprocess;
- no fact handed to the host, view, published event or KV entry, nor log
  holds it. Beside the column, it is written only in the engine's outbox row
  of each step's `job.create.v3` (`service_engine.integration_outbox`),
  swept after the engine's message retention (a published row about an hour
  after publication by default; a pending row stays until published, a
  failed one until its retention passes) and not reached by the erase; Jobs
  keeps its own copy with the job.

### The chain's priority

Since 0.9.0 a chain may ask Jobs for a priority, so a front can let its user
put one processing ahead of the others:

- the gesture that starts a chain names it — the upload request
  (`<p>RequestUpload(…, priority)`, pinned on the pending file for its
  commit's chain), `<p>ProcessFile(…, priority)` or
  `<p>RegeneratePage(…, priority)` — from 1 (lowest) to 5 (highest);
  out of range is `INVALID_PRIORITY`, refused before anything is recorded.
  None named asks for nothing: the `job.create.v3` leaves `priority` unset
  and Jobs' default applies;
- it is kept with the running processing like the Passport
  (`drive.file_processing.priority`), written in the transaction that starts
  the chain and named by its `ChainStarted { …, priority }` fact (left out of
  the payload when none was named), and **every step's job asks for it** on
  the `job.create.v3`: the first step — in the gesture, or when the source's
  promotion releases a step that awaited it — and each next step, when Jobs'
  end of the previous one releases it;
- it is set back to `NULL` at every end of the processing, with the
  Passport; a check constraint holds it to `processing` rows and to 1–5;
- the library never judges it against the initiator's ceiling: Jobs caps it
  at the maximum of the user the job runs for. A later `ProcessFile` or
  `RegeneratePage` names its own priority; nothing carries over from the
  upload's pin or a previous chain.

The state is **stored**, one row per processed file (`drive.file_processing`,
the `drive_file_processing` aggregate, soft-EDA like every library aggregate):

| Column | What it holds |
|---|---|
| `file_id` | the file (primary key; the row goes with the file) |
| `version` | one per event of the file's processing |
| `state` | `processing`, `ready` or `failed` |
| `job_id`, `step_index` | the file's last job — the running one while `processing` — and its chain step (unique) |
| `trigger`, `triggered_by_id`, `triggered_by_name`, `job_created_at` | the gesture that started the chain, its initiator, when the job was created |
| `error_code`, `error_message` | why a `failed` file failed (required then, absent otherwise) |
| `plan`, `plan_index`, `plan_label`, `plan_at` | where the running job's runner says it is: its plan, the latest step it started |
| `cancel_requested_at` | a user asked to cancel the running job (the first request) |
| `past_job_ids` | the file's earlier jobs, so a late fact about one is recognised and recorded as ignored |
| `updated_at` | the processing's last change: every status change (a chain started, a job created or ended, a cancel request), never a progress fact nor Jobs' information |
| `passport` | the Passport the running chain acts under ([The chain's Passport](#the-chains-passport)); `NULL` unless `processing` (0.7.0) |
| `next_job_id` | the minted id of the chain's next step's job, held from the previous step's final report until Jobs ends that step's job (`job_id`); `NULL` otherwise, and always outside `processing` (0.8.1) |
| `priority` | the priority every step's job of the running chain asks Jobs for, 1 to 5 ([The chain's priority](#the-chains-priority)); `NULL` when its gesture named none, and always outside `processing` (0.9.0) |

No row: `PENDING` without `committed_at`, `READY` with it (a stored,
unprocessed file is ready). A row: its `state`; `processingError` its
`error_code` (the runner's declared `reasonCode`; a Jobs failure's
`failure_report.reason_code`, else its `failure_cause`; a rejection's
`reason_code`; `cancelled`). Every gate, affordance, view and the
`file_counts` helper read it. Every writer of a file's processing locks the
file row first, then the processing row — a gesture locks the file before
reading its status, so two gestures never both see the same last job — and a
new job is only ever created once the file's last job ended — a chain's
first step on a settled file, a next step once Jobs itself ended the
previous one: at most one job runs per file, for the library and for Jobs. `ruleset_id` and
`steps` stay on the File for replay; `progress` is `null` outside
`PROCESSING`. A file's `updatedAt` is the latest of its own row's `updated_at`
(every event of the file) and its processing's.

A file's results live apart from the file, in `drive.file_processed`: the
indexer's triple, with the pages (`drive.file_page`) and the extracted images
(`drive.file_image`) hanging off it — what the workers produced, nothing
else. The row is created by the first write that needs it (a report, an
image request, a page edit) and goes with its file.

**Reprocessing rewrites in place.** Nothing is wiped when a chain starts:
the previous pages, images and indexing stay readable while the new run
reports over them. A reported page replaces the page of the same number,
except that an `upload` or `reprocess` run keeps a page a person edited
(origin `EDITED`); a `regenerate_page` run, asked for that very page,
overwrites it. Images are replaced by name as the runner requests them, the
indexing whenever a report carries one. When the chain's last step lands its
final report, the chain concludes: every page numbered above the file's page
count is deleted — **an edited page included**: a document that got shorter
has no page 7, whoever wrote it — and every image no remaining page's
markdown references any more (matched on the whole name, as for a
regenerated page) is dropped and its object released (`ImagesDropped`); a
trimmed page leaves its live windows as a `DriveRemove` without a cause. A
reprocess that fails lands the file `FAILED` with the previous results still
readable — overwritten in part by what the failed run reported before it
failed; the next reprocess rewrites them again.

A file stuck in `PROCESSING` has one way out, the user's
`<p>CancelProcessing` (above): the library keeps **no deadline** of its own.
Jobs refuses at creation a runner type it knows and no longer accepts jobs
for (`creation_rejected` `runner_type_retired`: the file fails at once), but
it accepts a runner type it does not know and never dispatches its job — as it
never fails a job no live runner picks up. Such a file waits in `PROCESSING`
until someone cancels it; Jobs' `cancelled` then lands it `FAILED`, and a
reprocess (a fixed rule, a started runner) starts over. The library's copy
of the runner-type catalogue (below) is information only: a rule may name any
runner type, and a step's job is created whatever the copy says. The
cancel relies on Jobs answering: a job Jobs holds as settled or does not know
at all (a host or Jobs database restored to an earlier point, a job deleted
in Jobs) never gets a `cancelled`, and its file stays `PROCESSING` — deleting
the file is then the way out (see Follow-ups).

A `creation_rejected` `duplicate_active_entity` means Jobs still holds a live
job on the file that the library does not count as live (a lost
`job.finish`, a restored host database, a cancel and a create that crossed on
Jobs' separate consumers). When the job Jobs names (`params.activeJobId`)
belongs to this file of this host (`sourceEntityId`, `sourceBc`), the library
stages `job.cancel.v2` for it; the rejection lands the file `FAILED`
`duplicate_active_entity`, and the user's reprocess gets through once Jobs
cancelled it (a cancel is idempotent). `DeleteFile`, `DeleteFolder`,
`delete_drive` and `delete_drive_in_reaction` stage `job.cancel.v2` for the
running job of every file they remove, and the later `cancelled` fact finds
no file. `freeze_drive` stages it for the running job of every file of the
drive and ends the job at once (below).

### Freezing a drive

`br_drive::freeze_drive::<H>(ops, &meta, drive_id) -> DriveFrozen {
cancelled, abandoned }` (since 0.5.1) closes a drive in the host's own
gesture and transaction — a mutation, a bulk mutation or a reaction, `meta`
its hand (`FactMeta::of(principal, now)` or `FactMeta::of_reaction(cx)`) —
so no work lands on it afterwards:

- every running processing of the drive's files ends, as a cancel:
  `job.cancel.v2` is staged and the job ends **there**, cancelled
  (`JobCancelSent`, then `JobCancelledOnFreeze`); the file is `FAILED`
  `cancelled` at once, the runner's next call about the job meets
  `JOB_NOT_ACTIVE`, the next step of its chain is never launched, and Jobs'
  own `cancelled` — or any later end — is recorded as `JobFactIgnored`
  (`job_already_ended`) and changes nothing, even when Jobs drops the cancel.
  A file whose next step is held (its last job reported done, Jobs' end not
  in yet) has nothing running to cancel: the held step is skipped
  (`StepSkipped`), the file is `FAILED` `cancelled`, and no `job.cancel` is
  staged;
- every pending upload of the drive (`committed_at` unset, landed or not) is
  abandoned as its upload deadline would abandon it: `UploadAbandoned`, the
  row deleted, its blob released; a later commit meets `FILE_NOT_FOUND`.

Every fact reaches `record_facts` in the gesture's transaction; stored,
processed and failed files are untouched; a second freeze ends nothing more;
`DRIVE_NOT_FOUND` for an unknown drive. The library stores **no** frozen
flag: nothing but the host's gesture needs one. The host's gate keeps
refusing new gestures on the drive (its own closed state), and the
library's refusals cover everything already in flight — a runner's report
(`JOB_NOT_ACTIVE`), a late commit (`FILE_NOT_FOUND`), a deadline (nothing
left), Jobs' facts (ignored). What a flag could add is a gesture that passed
the host's gate **before** the freeze committed and runs after it (a
`ProcessFile` or a `RequestUpload` crossing the freeze): the gate decides on
the principal as the request found it. Such a gesture's facts
(`ChainStarted`, `UploadTicketIssued`) reach `record_facts` in its own
transaction, where a host that must close that window checks its own closed
state under its own lock and refuses (`EngineError::PolicyRefused`). An
extracted image whose upload ticket was issued before the freeze may still
land on its file (`ImageAvailable`). The freeze stages one impact per file it
changes: a drive's in-flight files are few.

### Drives from a reaction

`delete_drive` needs the engine's bulk pipeline (`&mut Bulk`), which only a
mutation registered with `register_bulk` gets. A host deleting a drive from a
**reaction** calls `br_drive::delete_drive_in_reaction::<H>(cx, drive_id) ->
DriveDeleted` (since 0.5.1) on the reaction's `Reaction`: the same effects —
every file deleted with its pages, images and renditions in one set-based
statement, every object released, the running job of each file cancelled, each file's
`DriveDeleted` fact handed to `record_facts` under the reaction's message
(`causation_id`, the sender as the actor) — and `DRIVE_NOT_FOUND` for an
unknown drive (a host making its reaction idempotent looks its own object up
first, as the example's does). The engine offers a reaction no bulk pipeline
and no projector reset, and still counts its impacts against
`impacts_per_commit`: the files are impacted one by one up to
`BULK_RESET_THRESHOLD`, and past it not at all — live `DriveChanged`
sessions catch up on the repopulation the host's visibility change stages
(`impact_principal_facts`, as the example host stages for the owner of a
retracted workspace), or on their next reset. It takes the `Reaction` rather
than a bare `Ops` so the facts always name the message that caused them.

The catalogue copy: `drive.known_runner_type` (`runner_type`, `lifecycle`,
`version`, `seen_at`) is fed by the optional `br_drive::watch_runner_types` —
a KV watch of `PUBLISHED_LANGUAGE` opened first, then a scan under
`jobs.runner_type.`, then the watch drained: a change landing while the scan
runs is in the watch whether the scan saw it or not, and applying it again is
harmless, so no put or delete is lost between the scan and the watch. A type
Jobs retires leaves the bucket and the copy. Per entry, it is tolerant of a
JSON value that is not a runner-type entry, one naming another type than its
key, or a name the copy cannot hold (empty or over 128 bytes) — warned and
left out — and strict on the wire: an entry whose `version` is not
`contract_jobs::runner::WIRE_VERSION` is logged as an error and left out.
Once the watch follows the bucket, a value that is not JSON at all only takes
its type out of the copy. The scan is less forgiving: the engine's KV scan
decodes every value it lists and gives up on the first that is not JSON, so
such a value in the bucket at start-up (or at a restart after a fault) stops
the scan — the copy keeps what it held, and the watch logs the key and
retries, pausing 1 s doubling to 1 min, until Jobs replaces or deletes the
value. The same pause follows any other fault. It is read by the save's
`unknownRunnerTypes` and by `<p>RunnerTypes`, never by a gesture's decision:
no readiness reason, no deferred launch, no refusal.
It is a hand-rolled watch and not the engine's mirror kit because a
registered mirror holds the engine's readiness until it converges, and this
copy is information only: nothing may wait for it. Nor does every host have
the `PUBLISHED_LANGUAGE` bucket — only one that starts the watch needs it.

The runner source presign (`<p>RunnerContext`'s `sourceUrl`) goes through the
`drive_runner_sources` view scoped to the one file the job names, and only
while that job is the file's running one — never a population of every
in-flight file.

## Facts handed to the host

The library keeps **state tables only**, and ships no fact table: each host
owns **one** fact table for everything it does, the library's objects
included, and the library hands it its facts through
`DriveHost::record_facts(conn, &[DriveFact])`, **in the transaction** of the
gesture that changed the state. A failing `record_facts` rolls the whole
gesture back. Every aggregate of the library is soft-EDA, the engine's way
(`PersistenceStyle::SoftEda`): each state-changing method pushes one event
and bumps the aggregate's `version`; the engine hands the pending events to
the store's `save` / `create` (`Aggregate::pending_events`), which writes the
state row, then the facts — `seq = base_version + offset + 1`. The writes
that change many rows without loading an aggregate — a folder move or
delete, a drive delete, a label deleted off its files, a runner report's
pages, a chain's trimmed pages — bump each row's `version` in SQL
(`RETURNING version`) and hand one fact per row. The engine's post-save
policy cannot carry this: it runs synchronous pure domain logic and writes
no row.

```rust
pub struct DriveFact {
    pub noun: &'static str,           // drive_file, drive_page, drive_label, drive_ruleset, drive_file_processing
    pub key: serde_json::Value,       // the aggregate's key: a UUID, a page {file_id, number}
    pub seq: i64,                     // per (noun, key), gap-free from 1
    pub version: i32,                 // the payload's schema version
    pub event_type: &'static str,     // the event's kind
    pub payload: serde_json::Value,   // the event, tagged by "kind"
    pub meta: FactMeta,
}

pub struct FactMeta {                 // aligned on br-core-events' EventMetadata
    pub actor_id: Uuid,               // the effective identity (nil when a message names none)
    pub actor_kind: ActorKind,        // Human | Service (a runner is a service account)
    pub is_runner: bool,              // a service account holding the host's runner scope
    pub impersonator_id: Option<Uuid>,// the admin behind an impersonated session
    pub correlation_id: Uuid,         // the gesture; a reaction's message correlation
    pub causation_id: Option<Uuid>,   // the inbound message a reaction handles
    pub occurred_at: DateTime<Utc>,   // the engine clock
}
```

The reference fact table a host is expected to create (the example host
creates it as `workspace_fact`, and inserts a batch in one statement):

```sql
CREATE TABLE <host>.fact (
    id uuid PRIMARY KEY, noun text NOT NULL, key jsonb NOT NULL,
    seq bigint NOT NULL CHECK (seq >= 1), version integer NOT NULL CHECK (version >= 1),
    event_type text NOT NULL CHECK (event_type <> ''), payload jsonb NOT NULL,
    actor_id uuid NOT NULL, actor_kind text NOT NULL CHECK (actor_kind IN ('human','service')),
    is_runner boolean NOT NULL DEFAULT false, impersonator_id uuid,
    correlation_id uuid NOT NULL, causation_id uuid, occurred_at timestamptz NOT NULL,
    UNIQUE (noun, key, seq)
);
```

The unique `(noun, key, seq)` makes a lost update impossible to hide: two
writers of one aggregate would hand the same `seq`.

| Noun | Events (`kind`) |
|---|---|
| `drive_file` (`FileEvent`) | `UploadTicketIssued { drive_id, path, name, title, media_type, size_bytes }`, `UploadRulesetChosen { ruleset_id }` (0.5.1), `UploadPriorityChosen { priority }` (0.9.0), `UploadCommitted`, `UploadAbandoned`, `Renamed { from, to }`, `Moved { from_drive, to_drive, from, to }`, `FolderMoved { from_path, to_path }`, `Retitled { from, to }`, `MetadataChanged { metadata }`, `LabelsChanged { added, removed }`, `ImageUploadTicketIssued { name }`, `ImageAvailable { name }`, `ImagesDropped { names }`, `RenditionUploadTicketIssued { name, rendition_kind }`, `RenditionAvailable { name, rendition_kind }`, `RenditionReplaced { name, rendition_kind }` (0.8.0), `ReportStored { job_id, done }`, `Deleted`, `FolderDeleted { prefix }`, `DriveDeleted` |
| `drive_page` (`PageEvent`) | `Reported { job_id, origin }`, `Edited`, `Trimmed` |
| `drive_label` (`LabelEvent`) | `Created { name, color, description }`, `Updated { name, color, description }`, `Deleted` |
| `drive_ruleset` (`RulesetEvent`) | `Created { name, trigger, media_types, steps, is_default }`, `Saved { name, media_types, steps, is_default }`, `Deleted` |
| `drive_file_processing` (`ProcessingEvent`) | `ChainStarted { trigger, ruleset_id, steps, priority }` (`priority` since 0.9.0, absent when none was named), `JobCreated { job_id, step_index, runner_type }`, `JobReportedDone { job_id }`, `JobReportedFailed { job_id, reason_code, message }`, `JobFailed { job_id, failure_cause, reason_code, note }`, `JobCancelled { job_id }`, `JobCancelledOnFreeze { job_id }` (0.5.1), `JobCreationRejected { job_id, reason_code, params }`, `JobCancelSent { job_id }`, `StepSkipped { step_index, runner_type, after_job_id }`, `StepAbandoned { step_index, runner_type, after_job_id, reason_code }` (0.7.0), `NextStepHeld { step_index, runner_type, job_id, after_job_id }` (0.8.1), `SourceAwaited { step_index, runner_type, job_id }` (0.8.2), `AwaitedStepDropped { step_index, runner_type, job_id, reason_code }` (0.8.2), `JobPlanDeclared { job_id, run_id, labels }`, `JobStepStarted { job_id, run_id, index, label, started_at }`, `JobQueued { job_id, runner_type }`, `JobStarted { job_id, run_id }`, `JobCompleted { job_id }`, `JobFactIgnored { job_id, received, why }` |

Every payload is at schema version 1 (`FILE_EVENT_VERSION`,
`PAGE_EVENT_VERSION`, `LABEL_EVENT_VERSION`, `RULESET_EVENT_VERSION`,
`PROCESSING_EVENT_VERSION`). A deletion's last fact (`Deleted`,
`UploadAbandoned`, `FolderDeleted`, `DriveDeleted`, a page's `Trimmed`, a
label's or a rule's `Deleted`) takes the row's next version; what cascades
with a deleted file (its pages, its processing) hands nothing more. The live
views keep speaking their causes (`FileCause`, `PageCause`, …): the facts are
not deltas. Every fact names what happened in the library's past — a ticket
issued, a cancel sent, a step skipped — never a request: the wire causes keep
their 0.4.0 names (`UploadRequested`, `ImageRequested`, `CancelRequested`),
the facts do not.

A page fact carries no text. A host that keeps its own copy of the text (a
search index, say) reads it through the library (since 0.10.0), never with
SQL on the `drive` tables: `br_drive::read_page(conn, file_id, number)`
answers `Option<RunnerPage>` (`number`, `markdown`, `origin`, `updatedAt`),
`None` when the page does not exist (after `Trimmed`, say);
`br_drive::read_pages(conn, file_id)` answers every page of the file, in
order. A host that reacts to a `drive_page` fact calls them in
`record_facts`, on the connection it is given: the library writes the page
before it hands the fact, so the read sees the text of that fact, in its
transaction. The reads ask no gate: the host decides who gets the text.

A host that edits a page together with a row of its own calls
`br_drive::edit_page_markdown(ops, principal, file_id, number, markdown)` in
its own mutation (since 0.10.1). The page and the host row commit in one
transaction. The function is the decision of the `<p>EditPage` gesture: it
asks the host's gate for that principal (`EditPage { file }`), it refuses
`FILE_NOT_FOUND` and `PAGE_NOT_FOUND`, it records the `Edited` fact and it
sends the page to the live views. A refusal fails the host's mutation, so the
host row is not written.

Every write goes through the engine's pipeline locks: an aggregate is loaded
with `cx.load` / `cx.load_many` before it is written, in the engine's order —
store type, then encoded key — wherever two nouns meet (a label's files
before the label, a file before its processing). Deleting a label loads the
files it is on, then the label, then any file linked to it meanwhile;
`SetFileLabels` loads the file, then every label it touches, so the two
serialise and never wait on each other the other way round. A page or an
image is written after its file's lock, as every bulk write of pages and
images is. The only other lock is the name lock of label and rule saves
(`pg_advisory_xact_lock` on the catalogue, since 0.2): what a create or a
rename claims — a name, a default's patterns — has no aggregate to load, the
engine offers no pipeline lock for it, and it is always taken before any
aggregate lock.

The last change is **state**: `drive.file.updated_at`,
`drive.file_page.updated_at` / `updated_by`, `drive.label.updated_at`,
`drive.ruleset.updated_at` and `drive.file_processing.updated_at` are written
by the store with every event of their object (a file's image and label
changes included); a file's `updatedAt` is the latest of its row's and its
processing's. The creation columns (`created_by`, `created_at`) are written
once.

## Erase

The library implements the engine's `Erasable` for its rows and registers it
at `br_drive::register`; the host drives it through the engine's erase
pipeline (`engine.eraser().erase(person)`), never through a GraphQL root, and
the pipeline records the erasure, purges what the manifest names and emits
the engine's `PersonErased` fact. `DriveHost::erase_mode` picks the mode:

- `Anonymise` (default): every `created_by` the person left on drives,
  files, labels, label links and rules, the initiator of the chains they
  started (`drive.file_processing.triggered_by_*`) and the `updated_by` of the
  pages they wrote last is rewritten to `br_drive::REDACTED_PERSON` (the nil
  UUID); nothing is deleted. The Passport a running chain acts under
  (`drive.file_processing.passport`) is dropped when it is the person's own,
  and when the person is its impersonator (an administrator who borrowed the
  initiator's session — the Passport's `impersonator`): the chain is not
  carried on as, nor on behalf of, someone erased, and its **next** step ends
  it `FAILED` `passport_missing`. The step running at the erase is not
  stopped: its job already carries the Passport, and it runs until its
  runner reports. The facts naming the person live in the host's
  fact table: their erasure is the host's.
- `Delete`: every file the person created is deleted (its pages, images,
  renditions and label links cascade, its source, image and rendition objects
  are purged through the manifest), then the
  rest is anonymised. A job still running on such a file is not cancelled —
  the erase pipeline's `Ops` has no outbound identity — the deleted file
  refuses the runner's next call, and the job is left to Jobs (its run
  backstops; a job no runner picked up waits for an administrator's cancel in
  Jobs — the file, and its cancel affordance, are gone). Drives
  are the host's to delete (`delete_drive`). The erase context cannot stage a
  projector reset, so live sessions are told file by file up to
  `BULK_RESET_THRESHOLD` and catch up on their next reset past it.

A second erase of the same person is absorbed by the engine (`fresh: false`)
and changes nothing.

## Data migrated directly into the schema

The library offers no import gesture: a host that moves an existing corpus
in writes the `drive` schema itself, in its own migration. Such rows must
hold the invariants the library's own writes hold, or the library will
misread them:

- a file is confirmed (`committed_at` set) once its source object is stored
  and verified; a file without it is a pending upload — `PENDING`, neither
  downloadable nor processable;
- the source, image and rendition objects are engine blobs (`service_engine.blob`), under
  the object keys and with the size and SHA-256 the engine records for them —
  the library never reads a key or a digest it did not mint;
- a file's results live in `drive.file_processed` (the indexing), with its
  pages and images hanging off that row; a page's `origin` says who wrote it
  (`runner`, `regenerated`, or `edited` for a person's correction, which a
  later reprocess keeps);
- no row of `drive.file_processing` unless its job exists in Jobs: a
  migrated file with results and no processing is `READY`, and a user's
  `ProcessFile` runs its `upload` rule from there;
- every state row carries `version` 1 (and `updated_at`): the host's fact
  table then receives the rows' next facts from `seq` 2, so a host that
  migrates rows in writes their first fact itself, or accepts facts starting
  at 2;
- every id is a UUIDv7 (Jobs refuses any other as a source entity), and
  `created_by` names a person the host's erase knows.

## Reason codes

`DRIVE_NOT_FOUND`, `FILE_NOT_FOUND`, `FOLDER_NOT_FOUND`,
`FILE_NOT_PENDING`, `FILE_NOT_READY`, `FILE_PROCESSING`, `FILE_TOO_LARGE`,
`UPLOAD_NOT_LANDED`, `INVALID_SHA256`, `INVALID_FILE_ID`, `INVALID_MEDIA_TYPE`, `INVALID_PATH`,
`INVALID_NAME`, `INVALID_TITLE`, `NAME_TAKEN`, `FOLDER_INTO_ITSELF`, `NOTHING_TO_CHANGE`,
`KEY_REUSED`, `RUNNER_SCOPE_REQUIRED`, `JOB_NOT_ACTIVE`, `SOURCE_NOT_AVAILABLE`,
`INVALID_IMAGE_NAME`, `IMAGE_UPLOAD_PENDING`, `INVALID_RENDITION_NAME`,
`INVALID_RENDITION_KIND`, `RENDITION_UPLOAD_PENDING`, `INVALID_PAGE`,
`INVALID_PAGE_ORIGIN`, `PAGE_NOT_FOUND`, `INDEXER_FIELDS_TOGETHER`,
`INVALID_INDEXER_VALUE`, `BATCH_TOO_LARGE`, `RULESET_NOT_FOUND`,
`RULESET_NAME_TAKEN`, `INVALID_RULESET`, `DEFAULT_ALREADY_SET`,
`RULESET_MISMATCH`, `NO_RULESET_MATCHES`, `FILE_NOT_PROCESSING`,
`LABEL_NOT_FOUND`, `LABEL_NAME_TAKEN`, `INVALID_PRIORITY`,
`INVALID_LABEL`, `INVALID_FAILURE_REASON` — plus the host's own codes through
the gate, `admit`, the hooks and `record_facts`. On a `FAILED` file, `processingError` carries, from
the end of the file's last job (`drive.file_processing.error_code`): the `reasonCode` the runner
declared through `<p>RunnerReportFailure`, verbatim; the `reason_code` of the
failure report a runner sent Jobs, else Jobs' `failure_cause`; Jobs'
`creation_rejected` code (e.g. `duplicate_active_entity`,
`runner_type_retired`); `cancelled`; or, since 0.7.0, `passport_missing` /
`passport_unreadable` for a chain stopped before its next step (see
[The chain's Passport](#the-chains-passport)). The upgrade from 0.1 adds one more,
`interrupted`: a chain 0.1 left between two steps (the next step never asked
of Jobs), a job Jobs completed without the runner's final report, and a file
found `PROCESSING` without a job; a file that was `FAILED` before migration
`9121000007` keeps its stored error.

## Follow-ups

- The erase pipeline's `Ops` has no outbound identity and cannot stage a
  projector reset: a job running on a file deleted by an erase is not
  cancelled — the deleted file refuses its runner's next call, and a job no
  runner picked up waits for an administrator's cancel in Jobs (no backstop
  fires for it) — and past `BULK_RESET_THRESHOLD` deleted files, live
  `DriveChanged` sessions catch up on their next reset instead of receiving
  one `Remove` per file.
- The facts live in the host's fact table and outlive their object; their
  retention and their erasure are the host's. The library's erase rewrites
  its state rows without handing a fact (an erasure is no gesture of the
  library's), and deletes a person's files the same way in `Delete` mode.
- The drive rows (`drive.drive`), the image rows (`drive.file_image`), the
  rendition rows (`drive.file_rendition`) and the runner-type catalogue copy
  stay CRUD: a drive is created and deleted by the host's own gesture (the
  host records its own facts), an image's change is a fact of its file
  (`ImageUploadTicketIssued`, `ImageAvailable`, `ImagesDropped`), and so is a
  rendition's (`RenditionUploadTicketIssued`, `RenditionAvailable`,
  `RenditionReplaced`),
  and the catalogue copy is a cache of Jobs'. A chain's `ruleset_id` /
  `steps` snapshot on the file is recorded by `ChainStarted` on the file's
  processing, not by a file event.
- A migrated row (0.4.0 or an imported corpus) starts at `version` 1 with no
  fact in the host's table: its facts there start at `seq` 2.
- `drive.file_processing.past_job_ids` grows by one id per job of the file,
  for the life of the file (a GIN index serves the lookup of a late fact).
  A file reprocessed thousands of times may want a bound later.
- The stores implement the engine's 0.4.0 contract (one batched `read_many`
  per store, `row_lock` / `FOR UPDATE` locks); a one-key read is the engine's
  `PersistenceExt::load` over it.
- `select_ruleset` reads the defaults of one trigger per gesture — fine at a
  host's scale (tens of rules), noted for the record.
- The catalogue watch stamps `seen_at` from the database clock: it runs
  outside the engine's `Ops` and has no engine clock. Its health is not on the
  engine's readiness (nothing depends on it), and `<p>RunnerTypes` is a plain
  read with no live window: the watch stages no impact.
- Every pod of a host runs its own catalogue watch on the one shared table:
  the last writer wins. Each pod writes what the bucket held when it read it,
  so two pods converge once the catalogue stops changing, but a pod lagging
  behind may briefly write back an older value (or a type another pod just
  forgot) until its watch delivers the change.
- The catalogue watch receives every put of the whole `PUBLISHED_LANGUAGE`
  bucket and keeps the `jobs.runner_type.` keys client-side: the engine's KV
  facade has no prefix watch yet (an engine ask).
- A job Jobs holds on a file the library cannot tell about is cancelled only
  on a `duplicate_active_entity` rejection: nothing polls Jobs. A manual
  retry of a failed job in Jobs is not followed either — the file settled on
  the job's first end (`FAILED`), a later end is recorded as ignored, and
  the runner of the retried run is refused `JOB_NOT_ACTIVE`; the user
  reprocesses instead.
- A file whose running job Jobs holds as settled or does not know (a restored
  database, a job deleted in Jobs) stays `PROCESSING`: the cancel is sent and
  never confirmed. A host-privileged gesture settling such a job locally is
  not written yet; deleting the file is the way out.
- A runner report the library refuses (an invalid batch, say) is a refused
  mutation: its transaction rolls back, so nothing is recorded; the
  runner may then declare its failure (`<p>RunnerReportFailure`).
- The Jobs double serializes the commands it reads, so the crossing of a
  `job.cancel` and a `job.create` on Jobs' separate durables is modelled by
  dropping cancels (`drop_cancels`), not reproduced as a race — nor is the
  crossing of a `job.finish` and the next step's `job.create`: the scenarios
  prove instead that no `job.create` is sent before Jobs' `completed`
  (`chain_handoff`). Nor does it publish `completed` / `failed` on its own
  after a `job.finish` / `job.fail` — the scenarios publish them afterwards,
  to hand a chain on or to prove they change nothing.
- Engine 0.4.0's `Query::download` gates on the row's visibility, never on
  a window, but a view's `visible` sees the row and the principal only, not
  the job the runner names. The runner context resolver therefore still
  scopes the presign to the job's own file (a task-local set around the
  download, `br_drive::scoped_to_job`), and `RunnerSources::visible`
  re-checks that the job is still the file's active one; a job-aware gate in
  the engine would remove the scoping.

## The example host

`crates/br-drive-example` is the reference host: a thin kernel (principal,
facts, faults, the `DriveHost` impl — its `record_facts` inserts into the
reference fact table, `workspace_fact`, and refuses one title and one
runner type, the suite's proof that a refused fact rolls the gesture back;
its `process_on_commit` comes from its settings — on for the binary,
`DRIVE_PROCESS_ON_COMMIT=false` to turn it off — and the suite runs its
two-gesture scenarios with it off), one `workspace` slice (the host object a
drive hangs off, owner-only gate: `workspaceCreate` / `workspaceDelete` /
`workspaceTransfer`; the `workspace:manage` scope on
a human passport is its `ManageRulesets` gate, any human reads the rules), the
embedded `drive` slice (its `ProcessFile` and `CancelProcessing` gates allow a
workspace's owner, like every per-file gesture), `workspaceFreeze` (the
owner freezes a workspace's drive: `freeze_drive` in a mutation — the example
stores no closed state of its own), a `retract` command
(`integration.cmd.workspace.workspace.retract.v1 { workspace_id }`, what a
roster sends when a person leaves) whose reaction deletes the workspace and
its drive with `delete_drive_in_reaction`, the workspace view's
`pendingFileCount` / `processingFileCount` / `failedFileCount` from
`processing_counts`, the catalogue watch — started from the `register` closure in
`src/bin/service.rs`, and by the test boot once its fallible steps are done
(`BootOptions::watch_catalogue`, on by default) — a
`{"hold": true}` metadata rule refusing to move or delete a file (the per-file
rule the folder scenarios meet), a `workspace:sweep` scope allowed folder
gestures but no file, an `admit` refusing a deactivated account at every root
(`ACTIVE_USER_REQUIRED`; the example reads the passport's `is_active`, a real
host its roster), `src/bin/service.rs` handing everything to the engine boot kit, and `tests/`
— the harness spawns real PostgreSQL roles, `nats-server` and SeaweedFS (`weed server -s3`), boots
the host in process and drives it over GraphQL and a real
`graphql-transport-ws` socket (and the gateway's `text/event-stream` leg for
the admission scenarios). Jobs is played by a stand-in that publishes the
real `contract-jobs` DTOs on the real subjects and reads the commands the host
stages for `jobs`. It judges every `job.create` the way Jobs does, in Jobs' order — the inputs
`svc-jobs` refuses before its domain (non-v7 ids, a blank or over-long display
name, a source not named by its producer), a runner type it retired
(`runner_type_retired`, and withdrawn from the catalogue it publishes in
`PUBLISHED_LANGUAGE`; any other type is accepted, published or not), a reused
id, a second live job on one source entity (`duplicate_active_entity`,
naming the live job), a self-named, terminal, deleted or unknown parent —
answering `creation_rejected` on its own and `cancelled` for a live job it
cancels (or dropping every cancel, to model one Jobs consumed too early), so a
contract violation fails the suite instead of passing it; the fake runner exercises the three runner roots.

## Running the example's suite

The suite needs a PostgreSQL superuser URL in `E2E_PG_ADMIN_URL` (fallback
`DATABASE_URL`), `nats-server` on `PATH`, and SeaweedFS's `weed` on `PATH` for
the blob scenarios (release 4.48, the binary of
<https://github.com/seaweedfs/seaweedfs/releases/tag/4.48>; it enforces the
checksum and size conditions of the POST policies the scenarios rely on).
`crates/br-drive-example/docker-compose.yml` brings up the three for a local
run of the binary itself.

```bash
E2E_PG_ADMIN_URL=postgresql://postgres:postgres@localhost:5432/postgres \
  cargo test --workspace --all-targets -- --test-threads=3
```

`BLESS_SCHEMA_FRAGMENTS=1 cargo test -p br-drive-example --test schema_fragments`
regenerates the committed per-slice SDL under `crates/br-drive-example/src/slices/*/schema.graphql`.

## AI disclosure

The code and the documentation of this repository were generated by an AI
system (Anthropic Claude) under the direction and review of BotResources.
BotResources takes full responsibility for them. This disclosure is made in
line with the transparency obligations of the EU Artificial Intelligence Act
(Regulation (EU) 2024/1689).

License: Apache-2.0.
