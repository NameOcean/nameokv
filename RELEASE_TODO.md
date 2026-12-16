# NameoKV — release preparation (v0.1.0)

Written 2026-12-09. The 14 MVP items in TODO.md are done; nothing has been
tagged yet and the repository is private. This is what stands between the
current `main` and a first release we use ourselves, in order.

## 1. Release gate

- [x] **Sidekiq compat job fails now and then.** Fixed 2026-12-09 (`610a22d`): the test raced Sidekiq's 10 s stats flush; the job then passed three runs in a row. On 2026-12-09 it failed at
  `6af8554`, `5953263` and `8f27ef1` and passed on the runs after:
  `sidekiq_e2e.rb:41: check failed: processed count 10` (12 expected).
  Likely a race in the test: Sidekiq writes its processed counter
  periodically, and the faster server reaches the check before the
  next write. Prove it (reproduce, or read Sidekiq's stats flush), then
  wait for the count in the test instead of checking it once. If it is a
  server bug, fix that instead. CI must be green (BullMQ included since
  streams landed on 2026-12-09).
- [x] **24-hour soak on hizir** (`scripts/soak.py`, AOF on, 8 workers).
  **Passed 2026-12-11 16:44 UTC** on the release build of `58ea6fb` (run
  48573210074): 629M operations in 24 h, `used_memory` flat at ~47 MB from
  the first hour, RSS 165-232 MB with no upward trend, control keys,
  stream and consumer group intact after restarting from the AOF and from
  the RDB, no errors. Log `/opt/kvbench/logs/soak-2026-12-10-164354.log`.
  Never run for 24 hours; the 12-minute local run is from 2026-12-08,
  before the striped keyspace, thread-per-core connections, the sharded
  keyspace lock, the TSC command timer and per-thread counters. Pass:
  RSS and `used_memory` flat after warm-up, no errors, data intact after a
  restart (RDB and AOF both load), no crash. `fab bench-soak` runs it;
  soak.py now restarts the server from the AOF and from the RDB at the end
  and checks 1000 control keys. (Right after an AOF load `DBSIZE` also
  counts keys that expired during the restart, until active expiry
  removes them; Redis does the same. Not data coming back.) Coordinate with the
  benchmark rule: one load on hizir at a time. Since 2026-12-09 the
  workload includes streams (capped logs with `MAXLEN ~`/`MINID`, XDEL,
  reads, `XREAD BLOCK`, RQ-style result streams) and a control stream is
  checked after both restarts; 12 minutes locally passed. Since 2026-12-09
  22:45 it also runs a consumer-group worker pool (XREADGROUP BLOCK, XACK,
  XAUTOCLAIM) and checks a control group after the restarts (12 minutes
  locally passed: +6.4% RSS). Queued behind the benchmark on the release
  build of `241550c` (release run 48422357273; log
  `/opt/kvbench/logs/soak-2026-12-09-224559.log`; expected to end around
  2026-12-11 morning); the `dc22805` run queued before was dropped.
- [x] **Remeasure the growth latency** (done 2026-12-11, `fab bench-grow`, docs/benchmarks.md: p50/p99 equal to Redis and Valkey, but NameoKV's worst single request was 3-13 ms in three runs of four against under 3 ms; cause open in TODO.md, not a release blocker) (TODO.md item 11: 0.25 ms worst-case
  `SET` while growing to 4M keys) on hizir instead of a busy laptop.

## 2. Documentation

- [x] **Full benchmark run** (done 2026-12-09 on `3f54edd`, page rewritten 2026-12-10) on hizir (whole matrix, 3 x 60 s; several
  hours) with Redis, Redis io8, Valkey, Valkey io8, Dragonfly and the
  release candidate; replace the 2026-12-08 "first look" in
  `docs/benchmarks.md` (written when NameoKV used 1-1.5 cores). Include
  memory per key and startup, and say plainly where NameoKV is behind:
  one hot key with pipelining (Redis io8 faster), memory per string key,
  startup time.
- [x] **CHANGELOG.md** (done 2026-12-09; numbers stay in docs/benchmarks.md): the 2026-12-09 work under Unreleased (striped
  keyspace with 1024 stripes, thread-per-core connections and the
  `connection-threads` directive, the string memory fix, the speed
  changes) and the known limits (no streams/BullMQ, replication, TLS, ACL
  users, keyspace notifications, cluster).
- [x] **README.md** (2026-12-09): multi-core described as it is now
  (stripes, thread-per-core, `connection-threads`), the old claim that a
  pipeline keeps the keyspace lock removed, the roadmap item checked; the
  stale memory-per-key and growth-latency numbers now point to
  docs/benchmarks.md. After the full run, put the memory figures back if
  the README should quote them.
- [x] `docs/commands.md` regenerated against Redis 8.6.2 on 2026-12-09: no
  change (174 supported, 15 partial, 86 missing).

## 3. Tag v0.1.0

Prepared 2026-12-10: branch `release-0.1.0` has the CHANGELOG move; the
release dry run of `58ea6fb` (run 48573210074, macOS included) passed every
job. The soak was requeued on `58ea6fb` (includes `e7c1a3d`, connection
buffers shrink back): started 2026-12-10 16:44 UTC, ends 2026-12-11 ~16:44
UTC, log `/opt/kvbench/logs/soak-2026-12-10-164354.log`: **passed**.
Tag only if no server code changed after `58ea6fb`.
Steps: KB `runbooks/nameokv-launch.md`.

- **2026-12-12:** CHANGELOG dated 2026-12-12 and merged into main, `v0.1.0`
  tagged on `09f0502` (moved once: the first tag's run failed on the
  uppercase image name `ghcr.io/NameOcean/...`, fixed in `09f0502`; nothing
  had been published). Release run 48883508654: every build job green, the
  **image push denied** (`permission_denied: write_package`): the package
  `ghcr.io/nameocean/nameokv` already exists (public, no tags) and this
  repository's Actions may not write to it. Fix in the package settings
  (github.com/orgs/NameOcean/packages/container/nameokv/settings →
  Manage Actions access → add `NameOcean/nameokv`, role Write), then
  `gh run rerun 48883508654 --failed`; the release job runs after the image.
- [x] **v0.1.0 released 2026-12-12 09:13 UTC** after the package access
  was granted and the failed jobs rerun: four tarballs (Linux x86_64 and
  aarch64 musl, macOS arm64 and x86_64) with SHA256SUMS (checked), image
  `ghcr.io/nameocean/nameokv:0.1.0` and `:latest` for amd64 and arm64
  (pulled and run logged out: `nameokv-server 0.1.0 (09f05024)`, same server
  code as the soaked `58ea6fb`). Branch `release-0.1.0` deleted.
- [x] (done 2026-12-12, see above) Move the Unreleased section to `## [0.1.0] - <date>`, tag `v0.1.0`,
  push the tag; `.github/workflows/release.yml` publishes the Linux
  (x86_64, aarch64) and macOS binaries with SHA256SUMS and the image on
  `ghcr.io/nameocean/nameokv`. Private while the repository is.
- [x] (not needed: the macOS jobs ran in the release run) If the macOS job isn't picked up again (runner capacity, seen
  2026-12-08): `gh run rerun --failed`, or pin `macos-15`.
  (2026-12-09 22:38: run 48422357273 of `241550c` built every job, macOS
  included, so the job works when a runner is free.)
- [x] (done 2026-12-12: checksums verified, binary and image report 0.1.0 / `09f05024`) Check the published artifacts: download, verify the checksums,
  start the binary and the image, `INFO server` shows the version and the
  commit.

## 4. First real use (dogfooding)

- [x] First workloads (2026-12-09): the Django caches of flystayride.com,
  techsciverse.com and promptpolis.com, in their own CTs, release build of
  `3f54edd`. KB: `runbooks/nameokv-in-projects.md`. ipaddress.world,
  yuix.org and topselfhosted.com stay on redis/valkey: their RQ queues
  need streams (RQ 1.12+ keeps job results in `rq:results:<id>` streams;
  rq 2.1.0 and 1.16.0 fail on `XREVRANGE`). pixcarry doesn't use Redis.
- [x] The RQ projects (2026-12-09, release build of `dc22805`):
  ipaddress.world, yuix.org and topselfhosted.com, cache and queues, data
  copied from their redis 6.0/6.2 RDB by `redis_local.py`'s queue mode
  (keys without a TTL compared per database; rolls back on a mismatch).
  A probe job through every live queue finished. KB:
  `runbooks/nameokv-in-projects.md`. Six projects on NameoKV now.
- [x] All six on the release build of `58ea6fb` (2026-12-11, after the
  soak): connection buffers shrink back, ipaddress.world back to 256 MB.
- [x] **A deploy path that follows our rule** (2026-12-09: `fab dist` here,
  then `fab setup-redis` in the project with `engine="nameokv"` in the shared
  `redis_local.py`; `engine="redis"` is the way back) (edit locally, commit, push,
  `fab deploy`; never by hand on a server): a `fab deploy` task that
  installs the released binary (or image) with `packaging/nameokv.service`
  and the config from the repo, and restarts it through systemd.
- [x] (cache-only hosts: loopback, `allkeys-lru`, `maxmemory 128mb`, no
  persistence, `connection-threads 2`) Config for the first host: `appendonly yes`, `appendfsync
  everysec`, `requirepass`, `maxmemory` and a policy if it is a cache,
  `bind` and protected mode for the host's network.
- [x] Migrate with `docs/migration.md` (copy the RDB, or `MIGRATE` live)
  and keep a way back: NameoKV's RDB and AOF load in Redis, so rolling back
  is copying the files back.
  **2026-12-15, every project of ours** (release build of `58ea6fb`, the
  soaked 0.1.0 code), through `redis_local.py` (now with `persist`, `bind`,
  `protected_mode`, `active`, and a way back that moves the data into
  Valkey / Redis 7+): unblockmaster and smallvoyage pairs (cache), tto pair
  (page cache, 1.5 GB moved with its RDB so it stayed warm), yayina,
  lumberjack (cache), fenerbahce and river (RQ, probe jobs ran), and
  nameocean on neo (cache, Django sessions and RQ moved: neo is
  **aarch64**, so `fab dist` now fetches both architectures; neo2 has
  NameoKV installed and off as the standby, failover.py/neo2.py start it on
  a takeover). 0.1.1 on all of them since 2026-12-15 (tto-a restarted onto
  it at 22:20 UTC: `redis_local.py` now restarts a process older than the
  installed binary). rspamd's own server on neo2 (port 6380, EVALSHA) moved
  2026-12-15 22:05 UTC on 0.1.1 (nameocean-fwd `nameokv-rspamd`; 21 keys,
  mail smoke test passed). emailengine was not moved: retired
  2026-12-16 (nameocean.net's bounces go through Mox and a webhook now), so
  every Redis/Valkey of our own projects is NameoKV. Third-party containers (glitchtip, immich: Valkey 9;
  owncloud on hizir: unix socket) wait for v0.2.0 items 1-2. KB:
  `runbooks/nameokv-in-projects.md`.
- [ ] Watch it for a week: `INFO`, `SLOWLOG`, memory, the application's
  errors. Write what we learn to the KB.

## 5. Public launch (the user decides when)

- [x] **Repository public since 2026-12-10** (before the soak and the tag, the user's call); https://nameocean.net/nameokv/ live the same day. The ghcr package is public (pulled logged out 2026-12-12) and the Show HN went up 2026-12-12 09:25 UTC (https://news.ycombinator.com/item?id=50864065); details in the KB `runbooks/nameokv-launch.md`.
  Was: make the repository public (the release becomes public with it; the
  ghcr image needs its package set public by hand), and decide on announcing it.
  Prepared 2026-12-10: page https://nameocean.net/nameokv/ (website commit,
  deployed together with the visibility change), secret scan of the whole
  history clean (gitleaks: one false positive, a sha256 in
  `bench/compare/versions.env`), Show HN title and first comment in the KB:
  `runbooks/nameokv-launch.md`. Order: soak passes → tag v0.1.0 → public →
  deploy the page → post.

## Not blocking the release

From TODO.md "After MVP", in order of how many users each unblocks:
keyspace notifications, TLS, ACL users, replication
(zero-downtime migration from Redis), hash field TTLs, client-side
caching, cluster; and the open speed and memory items (TODO.md task C:
memory per string key, startup, the rest of item 2).
