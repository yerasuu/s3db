# History, expiry and garbage collection

[Wiki index](README.md)

## History

`Collection::put`, `update`, `put_with_index` and the ops of `Collection::put_op` archive the value they replace under
`<prefix>/.history/<name>/`, keyed by the etag it had. That costs two extra reads and two extra writes per overwrite,
and one extra write per creation. `without_history()` turns it off. Other [transactions](transactions.md#history), `Singleton`, `Blob` and
[LSM tables](lsm-tables.md) keep none.

```rust
for version in NOTES.list_versions(b, "h").await? {
    let value: Option<Note> = NOTES.get_version(b, &cipher, "h", &version).await?;
    let at_ms = NOTES.version_timestamp(b, &cipher, "h", &version).await?;
}
let created: Option<u64> = NOTES.created_at(b, &cipher, "h").await?;
```

There is no rollback call: `get_version`, then `put`.

While the store can't be reached, an overwrite fails before it is sent (there is nothing to archive).

## Soft delete

```rust
let state: PurgeState = NOTES.delete(b, &cipher, "h").await?;
for (name, tombstone) in NOTES.list_tombstones(b, &cipher).await? {
    println!("{name} deleted at {}", tombstone.deleted_at_ms);
}
NOTES.restore::<Note>(b, &cipher, "h").await?;
```

`restore` undoes the last delete and fails if the name has been created again with another value. It works until the
tombstone is purged (`GcConfig::tombstone_purge_age`).

`list_tombstones` returns them all at once, so it fails with `ErrorKind::Refused` if they take more than
[`max_list_bytes`](configuration-and-backends.md#s3-parameters). A sweep reads those of one name at a time and has no
limit on how many names there are, but it deletes nothing of a name whose tombstones alone take more than that, which
only objects stored by somebody else can bring about, and returns the error.

**A delete is not erasure.** Archived versions stay, also after `delete_without_archive` or a hard expiry. To remove
them: `list_deleted_names`, `forget_deleted_history` (all deleted entries), `forget_history_version` (one version),
`forget_tombstone`. `list_deleted_names` never gives an entry that is there. To be sure on stores that
[leave some out of listings](configuration-and-backends.md#looking-for-hidden-entries), it makes two more requests for
each name it gives, and fails if one gets no answer.

An entry that is [queued](cache-and-spool.md#write-spool) to be created isn't a deleted one for `forget_deleted_history`:
its versions stay, with a warning in the log. Delete it, or call `recover_pending`, and call that again.

`forget_history_version` can leave the small record of when the version was archived, which holds nothing of the value,
if the store fails or somebody writes it again meanwhile. It logs a warning for each one left (target
`s3db::collection`), and calling it again removes it. On R2 and MinIO each version forgotten leaves
[a marker](configuration-and-backends.md#conditional-deletes) of 20 bytes, whose key has the name of the entry.

## Point-in-time reads

```rust
use s3db::{ReadSnapshot, Update};

let snapshot = ReadSnapshot::open(b, &cipher, Duration::from_secs(60)).await?;
NOTES
    .update(b, &cipher, "h", |n: &mut Note| {
        n.text = "v2".into();
        Ok(Update::Write)
    })
    .await?;
let old: Option<Note> = snapshot.get(b, &cipher, &NOTES, "h").await?; // the value before the update
snapshot.close(b).await?;
```

This is per entry, not a consistent view across entries. It sees only what history recorded; after a transaction with ops from
anywhere but `Collection::put_op`, or
in a collection `without_history`, it returns the newer value. The same goes for what
[`enqueue`](cache-and-spool.md#write-spool) delivers after the snapshot was opened: it gives an entry created that way,
or its newer value. Past `max_duration` reads fail. The snapshot's lease
keeps GC from pruning the versions it needs.

## Expiry (TTL)

```rust
use s3db::{ExpiryConfig, ttl};
use std::time::{Duration, SystemTime};

ttl::set_ttl(b, &cipher, &NOTES, "h", Duration::from_secs(3600)).await?;
let deadline: Option<SystemTime> = ttl::expiry_of(b, &cipher, &NOTES, "h").await?;
ttl::clear_expiry(b, &cipher, &NOTES, "h").await?;
ttl::set_expiry(b, &cipher, &NOTES, "h", SystemTime::now()).await?;

let report = ttl::expire_due(b, &cipher, &NOTES, SystemTime::now(), &ExpiryConfig::default()).await?;
```

- **Nothing expires until `expire_due` (or `MaintenanceScanner`) runs.** `get` doesn't check deadlines; call
  `expiry_of` if you need the exact instant.
- `ExpiryConfig { soft }` is `true` by default: expiry behaves like `delete` and can be restored.
  `ExpiryConfig::default().with_soft(false)` removes entries for good (their older history stays).
- **A deadline belongs to the name**, not to the value: deleting or recreating an entry doesn't clear it.
- Failures are in `report.failures`, not in the `Result`.
- Expired entries take space until `GcConfig::history_max_age` prunes them, unless `soft` is `false`.
- On an endpoint without conditional deletes (R2, MinIO), a name whose deadline was cancelled or carried out keeps a
  small object under `.expiry-at/`, until it is given a deadline again. On any endpoint, a name keeps one from then on
  if a process died while setting or cancelling its deadline and a sweep had to clean up after it, or if
  `clear_expiry` was called while an earlier call for the name, given up or without an answer, could still land.
- `clear_expiry` works at once in that last case too, and nothing expires after its `Ok`.
- `set_expiry`, `clear_expiry` or a restore can fail with "an expiry sweep may be deleting this entry".
  `compat apply --steps move-times` died halfway, and the original record of the deadline is damaged, so nothing tells
  whether a sweep had begun to delete the entry. Trying again doesn't help, and `expire_due` reports the entry in
  `failures` each time. To keep the entry, read it and `put` it again with the same value, after the error; otherwise
  `delete` it. Then repeat the call, which replaces the damaged record. Don't delete the record: that cancels the
  deadline while a delete may still be on its way. If the error says that the sweep is of a newer version, change the
  deadline with that version: this one doesn't touch what it can't understand. If the copy that `move-times` made is
  what is damaged, a restore replaces it and stops any sweep of that entry, unless the original is of a newer version.

## Garbage collection

```rust
use s3db::{GcConfig, gc};

let config = GcConfig::default().with_history_max_age(Some(Duration::from_secs(90 * 24 * 3600)));
let report = gc::sweep(b, &cipher, &NOTES, &config).await?;
assert!(report.is_complete());
```

`sweep` retries pending deletes, removes old tombstones, prunes history past `history_max_age`, and deletes expired
snapshot leases. What it couldn't read or finish is no error: check `is_complete()` of each report, and
`GcReport::unreadable`.

| `GcConfig` field | Default |
|---|---|
| `tombstone_retry_age` | 60 s |
| `tombstone_purge_age` | 30 days |
| `history_max_age` | `None`: history is never pruned |
| `unreadable_lease_max_age` | 24 h |

If you also queue writes with [`enqueue`](cache-and-spool.md#write-spool), keep `history_max_age` longer than writes can stay queued.

## A wrong clock

Ages and deadlines are shared by every machine that uses the bucket. With the `s3` and `r2` drivers s3db compares the
machine's clock with the store's, which comes in the `Date` of every answer. **If they are more than five minutes apart, all it
writes and compares goes by whichever is right**: history, tombstones, `set_ttl`, expiry, snapshots, writer leases,
transactions, backups and the ages of every sweep.

### Which clock is right

Two clocks that differ don't tell. This does:

| Store | Goes by |
|---|---|
| AWS or R2, over `https` | the store |
| any other (MinIO), with `time_servers` | what two clocks that don't depend on each other say: the machine's or the store's, and a time server's |
| any other, without `time_servers` | nobody: **what is written gets the later time, and what is deleted goes by the earlier** |

In the last case nothing goes too early, but a deadline comes later than it should. So with a store of your own set the
servers, which are asked over SNTP (UDP), at most once an hour, and only when the time is needed. s3db has none by default and never asks one that isn't
there:

```json
{"driver": "s3", "endpoint_url": "https://minio.internal:9000", "time_servers": ["ntp.internal", "time.example.com:123"]}
```

- **Give every machine the same ones.** If the store runs on the machine of the application they have one clock between
  them, so give two servers or more: one alone can't outvote them, nor they it.
- SNTP isn't authenticated, so one server is never believed against the rest. Use one of your network, or of your provider.
- If the store is the one that is wrong, s3db writes by the right time and still deletes by the earlier of the two, since
  others may have written by the store's.

### Finding out

**An error in the log about once a minute for as long as it lasts** (target `s3db::clock`, on the requests there are) says which
clock is wrong, by how much, since when, what s3db does and how to put it right. A warning says when it is over: after the
machine's clock is set, at the next answer; after the store's is, within an hour.

```rust
use s3db::{ClockVerdict, clock_skew};

let status = clock_skew::status(b); // no request: what the ones so far have said
if status.is_skewed() {
    eprintln!("{status}"); // verdict, store_ahead_secs, time_server_ahead_secs, lasting
}
let asked = clock_skew::learn(b).await; // asks if nothing has said the time yet
if asked.verdict == ClockVerdict::Undecided {
    eprintln!("set `time_servers` to find out which clock is wrong");
}
```

`HealthProbe::clock`, `GET /clock` of [the browser](rest-browser.md) and
[`s3db-inspect clock`](command-line-tools.md#clock) give the same.

### Containers and Kubernetes

**A container has no clock of its own: it has that of its host, and a pod that of its node.** Nothing inside can set it
without root and `CAP_SYS_TIME`, and setting it changes it for everything on that host. So put it right on the node:

```sh
timedatectl                      # "System clock synchronized" should be yes
timedatectl set-ntp true         # with systemd-timesyncd
chronyc tracking; chronyc makestep   # with chrony
```

Or, where NTP can't be reached, [`s3db-inspect clock --set`](command-line-tools.md#clock) as root on the node, by the time of the
store or of a time server.

On a managed cluster, replace the node if you can't reach it. A virtual machine that was suspended is a common cause.

For the probes:

- **Don't fail liveness for it.** A restart has the same clock, and s3db goes on working.
- Readiness: don't fail it either, unless your application does something of its own with the time. Pods of one node would
  all go at once.
- Expose `is_skewed()` as a metric, or alert on the errors of `s3db::clock`. The verdict tells whom to call: `machine_wrong` is that
  node, `store_wrong` the server of the store, and `undecided` asks for `time_servers`.

### Time zones

Every time of s3db is UTC, in what it stores, compares, logs and prints (a `Z` at the end says so), so neither `TZ` nor a change
to summer time makes any difference, and machines in several zones can share a bucket. But a clock can be wrong by a zone:
a hardware clock kept in local time (`timedatectl set-local-rtc 0` undoes that), or one set by hand. If the difference is
close to a number of half hours the error says so. Look at a clock with `date -u`.

### What to know

- **The date given to `set_expiry` is a time of this machine's clock**, as one made of `SystemTime::now()` is, and is moved
  by as much as that is wrong: an hour from now is an hour. So is a date that comes from elsewhere, which nothing tells
  apart. `expiry_of` gives the deadline by this machine's clock again, to be compared with `SystemTime::now()`.
- The `now` given to `expire_due` is taken back by as much as the machine is ahead, whatever it is. It is never moved
  forward: with a clock that is behind, entries expire later. `MaintenanceScanner` goes by the right time in both cases.
- The time is learned from the requests there are anyway. If s3db needs it before the first of them, it makes one `GET` of
  `.conf/clock`, an object that is never there, or two if the first doesn't settle it. If the machine's clock is set
  meanwhile, or the machine was suspended, it learns it again.
- The times that a corrected machine writes are right to about a second, and a snapshot or a history that spans several
  machines is no more exact than that.
- Up to five minutes nothing is corrected: keep every machine's clock in time (NTP).
- s3db doesn't touch the clock of the system, and the rest of your application uses it: set it all the same.
- With a `local` engine there is no other clock to compare with, and a [backend of your
  own](configuration-and-backends.md#writing-your-own-backend) can't say its time: the machine's clock is trusted. The
  ages of the files in the [spool](cache-and-spool.md#write-spool) go by the machine's too, which is the one that dates them.
- 0.8.x writes the time of its machine. Until every one is updated, what one with a wrong clock writes is still wrong. What
  was written before [can be corrected](#times-stored-by-a-wrong-clock), in part only if you know how that clock was wrong.

### Which answers count

A proxy on the way may have a clock of its own. So a `Date` only counts if:

- the answer is a success, a `404` or a `412`, doesn't come from a cache (`Age`), and took less than a minute;
- it is between 2026 and 2100;
- it is within five minutes of the time that the request was signed with. S3, R2 and MinIO refuse a signature that is a
  quarter of an hour off, so there the store has confirmed it. The SDK signs with the last `Date` it saw, so with a store that
  takes any signature it takes two answers in a row that agree. **A proxy that always gives the same wrong time to such a
  store can't be told from it.**

When in doubt, less is deleted:

- If answers that count contradict each other, as those of several servers with a clock each, the store counts for nothing
  in telling who is right. If nobody else tells, sweeps go by the earlier time
  and what is written gets the later one, for an hour since the last contradiction.
- If none counts, sweeps delete nothing for its age, with one warning in the log, and what is written has the machine's
  time. Transactions that nobody finishes and leases of writers that are gone go by the machine's as well, or they would
  block their keys for good.

### Times stored by a wrong clock

What was stored before keeps its time: a deadline an hour late, a tombstone that stays a year too long. Nothing corrects that by
itself. Set the clocks first, then look:

```sh
s3db-inspect --config s3.json clock stored \
  --history-max-age-secs 7776000 --tombstone-purge-age-secs 2592000          # writes nothing
s3db-inspect --config s3.json clock stored \
  --history-max-age-secs 7776000 --tombstone-purge-age-secs 2592000 --apply
```

In code they are `clock_skew::check` and `clock_skew::repair`:

```rust
use s3db::GcConfig;
use s3db::clock_skew::{RepairOptions, check, repair};

let config = GcConfig::default(); // the one your application sweeps with
let options = RepairOptions::default().with_gc(config);
let found = check(b, &cipher, &options).await?;
for skewed in &found.skewed {
    println!("{} {}: becomes due: {}", skewed.of, skewed.key, skewed.becomes_due);
}
let done = repair(b, &cipher, &options).await?; // `left` says what stays wrong, and why
```

The proof is the time at which the store says that it stored the object with the record (`LastModified`), and nothing else:

| The record says | Then |
|---|---|
| a time more than five minutes **after** it was stored | it is wrong. It becomes when it was stored, and a deadline moves by as much, so it lasts what it was given |
| an **earlier** one | it stays, unless you [say which clock was behind](#a-clock-that-you-know-was-wrong). That and a record that was written again later (a restore, `reencrypt`) look the same |
| a deadline given as a date, or from a release up to 0.8.1 | it stays, unless you say so there too: nothing says what it was counted from |

It covers the history, tombstones, creation times and `set_ttl` deadlines of every collection in the bucket. Snapshot leases are
only reported, as they end by themselves. Transactions, writer leases, backups, spools, LSM tables and databases aren't
looked at.

- **A corrected time can let a sweep delete at once** what it had kept for too long. Those are left, and reported, unless you
  pass `--allow-due` (`allow_due()`). Give the ages your application sweeps with to tell which: without them every version and
  tombstone counts as one. `0` is for history that is never pruned.
- **With a store of your own nothing is corrected until you say that its clock was always right**, with
  `--store-always-right` (`with_store_always_right()`). If it was behind for a while, times that were right look just as wrong.
  That it is right now is asked of [`time_servers`](#which-clock-is-right), and `repair` refuses without that.
- The application can go on meanwhile, but don't run it together with `reencrypt`. What changes, or an open snapshot may need, is
  left: run it again, as you do if it was cut short.
- Tombstones in the layout of 0.7.1 and older have to be [moved](command-line-tools.md#compat) first.

### A clock that you know was wrong

What a clock that was behind wrote proves nothing, and neither does a deadline of 0.8.1 or older. If you know of such a clock,
from its logs or those of NTP, say by how much it was off and when:

```sh
s3db-inspect --config s3.json clock stored \
  --history-max-age-secs 7776000 --tombstone-purge-age-secs 2592000 \
  --clock-behind-secs 3600 --from 2026-12-01T08:00:00Z --to 2026-12-03T17:30:00+01:00   # and then with --apply
```

```rust
use s3db::clock_skew::{ClockOffset, RepairOptions, WrongClock, check};
use std::time::{Duration, UNIX_EPOCH};

let [from, to] = [1_796_112_000, 1_796_315_400].map(|at| UNIX_EPOCH + Duration::from_secs(at));
let clock = WrongClock::new(ClockOffset::Behind(Duration::from_secs(3600)), from, to)?;
let options = RepairOptions::default().with_wrong_clock(clock);
let found = check(b, &cipher, &options).await?; // `is_proven` is false for what only you say
```

- **The period is by the right time, not by that clock, and is compared with when the store says that it stored each record.** It
  has to be over, and to end before the clock was put right. A time without its zone is refused: `Z` is UTC, `+01:00` an hour
  ahead of it. The command prints the period in UTC.
- An offset is more than five minutes and 366 days at most. For a clock that drifted, or several, run it once for each part.
- **A time is only moved if your offset explains it**: moved by it, it has to be when it was stored, to within five minutes. So
  what another machine with a right clock wrote in the period stays.
- **What was stored again after the period stays**, as after a restore or `reencrypt`: nothing says any more when it was
  written first. It is listed (`LEFT`, `WhyLeft::StoredSince`), as is what was stored in the period and is off by something else
  (`WhyLeft::OtherOffset`).
- **No time is moved twice**, however often you run it and with whatever period and offset. The write that corrects a record
  also marks it (`corrected_from_ms`, what it said before), so one that was cut short can just be run again. Something that
  writes a new time there, as another `set_ttl`, leaves the mark out. Nor can a wrong statement be taken back by a second one.
- `--unsaid-deadlines` (`with_unsaid_deadlines()`) is for the deadlines that don't say what they were counted from: of 0.8.1
  and older, and those given to `set_expiry`. **There is nothing to check those against, so all that were stored in the period
  move**, right ones too: only use it if that clock's machine was the only one to write them, all of them counted from its
  time, and end the period before it was updated to 0.9, which makes up for the clock itself. Look at the list first.
- One that a sweep would then expire at once is left without `--allow-due`, as above. That takes a clock that was ahead: what
  one that was behind wrote only gets later.
- A creation time that an open snapshot may go by is left until that is over, and an archived version from about when a
  migration was applied without its [history pass](backup-restore-migration.md#schema-migrations) until `migrate_history` has run.

## Maintenance

One call for both passes over every collection you register:

```rust
use s3db::{ExpiryConfig, MaintenanceScanner};

let scanner = MaintenanceScanner::new(config).with_expiry_config(ExpiryConfig::default());
for report in scanner.run(b, &cipher, &[&NOTES]).await? {
    assert!(report.is_complete());
}
```

Call it from your own timer. It doesn't run migrations, key rotation, LSM maintenance, transaction recovery, blob
orphan sweeps or spool delivery.
