"""
Fabric tasks for NameoKV's comparative benchmark (bench/compare/) on hizir.

    fab bench-setup [--run-id ID]      install Redis, Valkey, Dragonfly, NameoKV and memtier
                                       into /opt/kvbench on hizir (idempotent)
    fab bench-run --workload getset|"types multi"|all [--servers "redis nameokv"] [--quick] [--allow-busy] [--env "CONNS=50"]
                                       start one workload in the background on hizir
    fab bench-status                   is a run going, last log lines
    fab bench-stop                     stop a run, restore the CPU governor
    fab bench-build                    build HEAD on hizir as the `nameokv-dev` variant
    fab bench-profile --variant nameokv-dev --args "--pipeline=16 -t 10 -c 20" [--script "<lua>"]
                                       perf profile under a memtier load (--script: SCRIPT LOAD first)
    fab bench-soak [--hours 24] [--after-bench]
                                       scripts/soak.py against the installed NameoKV
                                       (--after-bench: start once the running benchmark ends)
    fab bench-perfstat --variant garnet [--args "--pipeline=16 -t 10 -c 20"]
                                       cycles, syscalls, context switches per request
    fab bench-fetch                    copy results into bench/compare/results/
    fab dist [--run-id ID]             the release build of HEAD's server code into dist/, for
                                       the projects' `fab setup-redis` (redis_local.py)
    fab bench-uninstall                remove /opt/kvbench and the memtier image
    fab homebrew [--tag vX.Y.Z] [--dry] Formula/nameokv.rb in NameOcean/homebrew-tap for a release

The scripts are shipped from the committed tree (`git archive HEAD`), so a run
always matches a commit. The NameoKV binary is the x86_64 musl artifact of a
release workflow run (the build we ship): by default the newest successful run
whose server source (crates/, Cargo.*) equals HEAD's; start one with `gh workflow run release.yml` (a manual run publishes
nothing). hizir has no GitHub access, so both are sent from here.

Nothing is installed system-wide. run.sh switches the CPU governor to
`performance` for the length of a run and restores it afterwards.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import tempfile

from fabric import Connection, task

HOST = os.environ.get("KVBENCH_HOST", "hizirremote")
ROOT = "/opt/kvbench"
SCRIPTS = f"{ROOT}/scripts"
ARTIFACT = "release-x86_64-unknown-linux-musl"


def _conn() -> Connection:
    return Connection(HOST)


def _local(*cmd: str) -> str:
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


def _ship_scripts(c: Connection) -> str:
    """Sends bench/compare from HEAD to /opt/kvbench/scripts; returns the commit."""
    if _local("git", "status", "--porcelain", "bench/compare"):
        raise SystemExit("bench/compare has uncommitted changes: commit them first")
    subprocess.run(["git", "push", "origin", "HEAD"], check=True)
    commit = _local("git", "rev-parse", "HEAD")
    c.run(f"sudo install -d -o $(id -un) -g $(id -gn) {ROOT}", hide=True)
    with tempfile.NamedTemporaryFile(suffix=".tar") as tar:
        subprocess.run(["git", "archive", "-o", tar.name, "HEAD:bench/compare"], check=True)
        c.put(tar.name, f"{ROOT}/scripts.tar")
    c.run(f"rm -rf {SCRIPTS} && mkdir -p {SCRIPTS} && tar -xf {ROOT}/scripts.tar -C {SCRIPTS} "
          f"&& rm {ROOT}/scripts.tar && echo {commit} > {SCRIPTS}/COMMIT")
    return commit


def _artifact_run(run_id: str | None) -> tuple[str, str]:
    """(run id, commit) of the release run whose binary we benchmark."""
    if run_id:
        sha = _local("gh", "run", "view", run_id, "--json", "headSha", "-q", ".headSha")
        return run_id, sha
    head = _local("git", "rev-parse", "HEAD")
    runs = json.loads(_local("gh", "run", "list", "-w", "release.yml", "-L", "30",
                             "--json", "databaseId,headSha,status"))
    for r in runs:
        if r["status"] != "completed":
            continue
        # Any commit whose server source equals HEAD's builds the same binary.
        same = subprocess.run(["git", "diff", "--quiet", r["headSha"], head, "--",
                               "crates", "Cargo.toml", "Cargo.lock", "build.rs"]).returncode == 0
        if not same:
            continue
        jobs = json.loads(_local("gh", "run", "view", str(r["databaseId"]), "--json", "jobs"))["jobs"]
        if any(j["name"].startswith("linux (x86_64") and j["conclusion"] == "success" for j in jobs):
            return str(r["databaseId"]), r["headSha"]
    raise SystemExit(f"no finished release run with a Linux x86_64 build of HEAD's server code ({head[:12]}): "
                     "run `gh workflow run release.yml`, wait for it, or pass --run-id")


def _download_binary(run_id: str, d: str, artifact: str = ARTIFACT) -> str:
    """The nameokv-server of the release run's Linux artifact (x86_64 by default), unpacked into d."""
    subprocess.run(["gh", "run", "download", run_id, "-n", artifact, "-D", d], check=True)
    bins = [os.path.join(r, f) for r, _, fs in os.walk(d) for f in fs if f == "nameokv-server"]
    if not bins:  # the artifact may hold a tarball instead of the bare binary
        tars = [os.path.join(r, f) for r, _, fs in os.walk(d) for f in fs if f.endswith(".tar.gz")]
        if not tars:
            raise SystemExit(f"no nameokv-server in artifact {artifact} of run {run_id}")
        subprocess.run(["tar", "-xzf", tars[0], "-C", d], check=True)
        bins = [os.path.join(r, f) for r, _, fs in os.walk(d) for f in fs if f == "nameokv-server"]
    return bins[0]


@task(help={"run-id": "release workflow run to take the binary from (default: newest for HEAD)"})
def dist(ctx, run_id=None):
    """dist/nameokv-server-{x86_64,aarch64}-unknown-linux-musl (and dist/COMMIT): the binaries
    the projects' redis_local.py installs (it picks the host's `uname -m`; neo is aarch64).
    Built by CI (release.yml), never on this machine."""
    run_id, commit = _artifact_run(run_id)
    here = os.path.dirname(os.path.abspath(__file__))
    out = os.path.join(here, "dist")
    os.makedirs(out, exist_ok=True)
    for arch in ("x86_64", "aarch64"):
        target = f"{arch}-unknown-linux-musl"
        with tempfile.TemporaryDirectory() as d:
            b = _download_binary(run_id, d, f"release-{target}")
            dest = os.path.join(out, f"nameokv-server-{target}")
            os.replace(b, dest)
            os.chmod(dest, 0o755)
        print(f"{dest}: release run {run_id}, server code of {commit[:12]}")
    with open(os.path.join(out, "COMMIT"), "w") as f:
        f.write(f"{commit}\nrelease run {run_id}\n")


TAP = "NameOcean/homebrew-tap"


@task(help={"tag": "the release to point the formula at (default: the newest release)",
            "dry": "print the formula instead of pushing it"})
def homebrew(ctx, tag=None, dry=False):
    """Formula/nameokv.rb in NameOcean/homebrew-tap, from packaging/homebrew/nameokv.rb.in and the
    release's SHA256SUMS. Run it after every release; it uses your `gh` login, no CI secret."""
    tag = tag or _local("gh", "release", "view", "--json", "tagName", "-q", ".tagName")
    version = tag.removeprefix("v")
    sums = _local("gh", "release", "download", tag, "-p", "SHA256SUMS", "-O", "-")
    here = os.path.dirname(os.path.abspath(__file__))
    with open(os.path.join(here, "packaging", "homebrew", "nameokv.rb.in")) as f:
        formula = f.read().replace("@VERSION@", version)
    for line in sums.splitlines():
        sha, name = line.split()
        target = name.removeprefix(f"nameokv-{version}-").removesuffix(".tar.gz")
        formula = formula.replace(f"@SHA_{target}@", sha)
    if "@SHA_" in formula or "@VERSION@" in formula:
        raise SystemExit(f"SHA256SUMS of {tag} misses a target the template needs:\n{sums}")
    if dry:
        print(formula, end="")
        return
    with tempfile.TemporaryDirectory() as d:
        subprocess.run(["gh", "repo", "clone", TAP, d, "--", "-q"], check=True)
        path = os.path.join(d, "Formula", "nameokv.rb")
        with open(path, "w") as f:
            f.write(formula)
        subprocess.run(["git", "-C", d, "add", "Formula/nameokv.rb"], check=True)
        if subprocess.run(["git", "-C", d, "diff", "--cached", "--quiet"]).returncode == 0:
            print(f"{TAP}: Formula/nameokv.rb already at {version}")
            return
        subprocess.run(["git", "-C", d, "commit", "-q", "-m", f"nameokv {version}"], check=True)
        subprocess.run(["git", "-C", d, "push", "-q"], check=True)
    print(f"{TAP}: Formula/nameokv.rb now {version}. Check: brew install nameocean/tap/nameokv")


@task(help={"run-id": "release workflow run to take the NameoKV binary from (default: newest for HEAD)"})
def bench_setup(ctx, run_id=None):
    c = _conn()
    run_id, nk_commit = _artifact_run(run_id)
    _ship_scripts(c)
    with tempfile.TemporaryDirectory() as d:
        c.put(_download_binary(run_id, d), f"{ROOT}/nameokv-server.incoming")
    c.run(f"bash {SCRIPTS}/setup.sh {ROOT}/nameokv-server.incoming {nk_commit} "
          f"&& rm {ROOT}/nameokv-server.incoming")


ALL = "rate types multi memory aof startup getset"  # short ones first, getset (~13 h) last


@task(help={"workload": 'getset | rate | types | multi | memory | aof | startup | notify, several in quotes, or "all"',
            "servers": "space-separated, default all six variants",
            "quick": "smoke test: 1 run of 5 s on small key spaces",
            "allow-busy": "run although a VM is up or the load is high",
            "env": 'extra settings for run.sh, e.g. "CONNS=50 SIZES=32"'})
def bench_run(ctx, workload, servers="", quick=False, allow_busy=False, env=""):
    c = _conn()
    # Before shipping: replacing the scripts under a running run.sh breaks it.
    if c.run("pgrep -f [k]vbench-run", warn=True, hide=True).ok:
        raise SystemExit("a benchmark is already running: fab bench-status")
    commit = _ship_scripts(c)
    env = " ".join(x for x in ["QUICK=1" if quick else "", "ALLOW_BUSY=1" if allow_busy else "", env] if x)
    workloads = ALL if workload == "all" else workload
    name = "all" if workload == "all" else workloads.replace(" ", "+")
    logf = f"{ROOT}/logs/{name}-$(date +%F-%H%M%S).log"
    # One results directory for the whole chain, even past midnight. A failed
    # workload doesn't stop the ones after it.
    loop = (f"for w in {workloads}; do bash {SCRIPTS}/run.sh $w {servers} || echo \"FAILED: $w\"; done; "
            f"echo ALL DONE")
    # setsid -f forks the run off this SSH session, so the command returns at once.
    c.run(f"mkdir -p {ROOT}/logs && cd {ROOT} && DATE=$(date +%F) {env} setsid -f "
          f"bash -c 'exec -a kvbench-run bash -c \"$0\"' '{loop}' "
          f"> {logf} 2>&1 < /dev/null; sleep 2; ls -t {ROOT}/logs | head -1")
    print(f"started {workload} (scripts {commit[:12]}); follow with: fab bench-status")


@task(help={"servers": "space-separated: redis valkey nameokv (default all three)",
            "runs": "fresh server per run"})
def bench_grow(ctx, servers="", runs=4):
    """Latency while the keyspace grows to ~4M keys (bench/compare/grow.sh), one
    client; results in results/<date>/grow.csv. A few minutes; waits for it."""
    c = _conn()
    if c.run("pgrep -f [k]vbench-run", warn=True, hide=True).ok:
        raise SystemExit("a benchmark is already running: fab bench-status")
    commit = _ship_scripts(c)
    print(f"scripts {commit[:12]}")
    c.run(f"cd {ROOT} && RUNS={int(runs)} bash -c 'exec -a kvbench-run bash {SCRIPTS}/grow.sh {servers}'")


@task
def bench_status(ctx):
    c = _conn()
    c.run("pgrep -fa [k]vbench-run || echo 'no run in progress'", warn=True)
    c.run(f"f=$(ls -t {ROOT}/logs/*.log 2>/dev/null | head -1); [ -n \"$f\" ] && echo \"== $f\" && tail -15 \"$f\"",
          warn=True)


SOAK = f"{ROOT}/soak"


@task(help={"hours": "how long the soak runs (0.1: a trial)",
            "after-bench": "wait for a running benchmark to finish, then start",
            "run-id": "release workflow run to take the binary from (default: newest for HEAD)",
            "upgrade-every": "minutes between upgrades in place under the load (SIGUSR2; 0: none)"})
def bench_soak(ctx, hours=24.0, after_bench=False, run_id=None, upgrade_every=0):
    """Runs scripts/soak.py (with soak_rq.py and soak_rpc.py, from HEAD) on
    hizir, under the name kvbench-run like a benchmark, so the two never overlap and bench-status / bench-stop
    cover it. The server is its own copy of a release build (default: the
    newest for HEAD's server code), so a benchmark's binary isn't touched.
    redis-py, RQ and pyredisrpc come from a venv in /opt/kvbench/soak (pinned in
    compat/python)."""
    c = _conn()
    run_id, nk_commit = _artifact_run(run_id)
    running = c.run("pgrep -f [k]vbench-run", warn=True, hide=True).ok
    if running and not after_bench:
        raise SystemExit("a benchmark is running: fab bench-status (or pass --after-bench)")
    scripts = ["soak.py", "soak_rq.py", "soak_rpc.py"]
    if _local("git", "status", "--porcelain", *(f"scripts/{s}" for s in scripts)):
        raise SystemExit("the soak scripts have uncommitted changes: commit them first")
    subprocess.run(["git", "push", "origin", "HEAD"], check=True)
    commit = _local("git", "rev-parse", "HEAD")
    pins = " ".join(shlex.quote(line.strip()) for line in open("compat/python/requirements.txt")
                    if line.startswith(("redis==", "rq==", "pyredisrpc==")))
    c.run(f"mkdir -p {SOAK} {ROOT}/logs")
    with tempfile.TemporaryDirectory() as d:
        c.put(_download_binary(run_id, d), f"{SOAK}/nameokv-server.incoming")
    c.run(f"chmod 755 {SOAK}/nameokv-server.incoming && "
          f"mv {SOAK}/nameokv-server.incoming {SOAK}/nameokv-server")
    for script in scripts:
        with tempfile.NamedTemporaryFile(suffix=".py") as f:
            f.write(subprocess.run(["git", "show", f"HEAD:scripts/{script}"], check=True,
                                   capture_output=True).stdout)
            f.flush()
            c.put(f.name, f"{SOAK}/{script}")
    c.run(f"test -x {SOAK}/venv/bin/python || ~/.pyenv/versions/3.12.2/bin/python -m venv {SOAK}/venv; "
          f"{SOAK}/venv/bin/pip install -q --disable-pip-version-check {pins}")
    # The name is built from a variable: a command line that contains it
    # would find itself in the wait loop.
    wait = "while pgrep -f [k]vbench-run >/dev/null; do sleep 60; done; " if running else ""
    note = f"soak of {nk_commit[:12]} (release run {run_id}), scripts {commit[:12]}"
    if float(upgrade_every):
        note += f", an upgrade in place every {upgrade_every} min"
    soak = (f"echo {shlex.quote(note)}; "
            f"cd {SOAK} && {SOAK}/venv/bin/python -I {SOAK}/soak.py --hours {hours} "
            f"--bin {SOAK}/nameokv-server --upgrade-every {upgrade_every}")
    run = f"{wait}n=kvbench; exec -a $n-run bash -c {shlex.quote(soak)}"
    c.run(f"cd {ROOT} && setsid -f bash -c {shlex.quote(run)} "
          f"> {ROOT}/logs/soak-$(date +%F-%H%M%S).log 2>&1 < /dev/null; sleep 2; ls -t {ROOT}/logs | head -1")
    print(f"soak {'queued after the running benchmark' if running else 'started'}; "
          "follow with: fab bench-status")


@task
def bench_fetch(ctx):
    dest = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bench", "compare", "results")
    os.makedirs(dest, exist_ok=True)
    subprocess.run(["rsync", "-a", "--exclude", "raw/", "--exclude", "server-*.log",
                    f"{HOST}:{ROOT}/results/", dest + "/"], check=True)
    subprocess.run(["rsync", "-a", f"{HOST}:{ROOT}/manifest.txt", dest + "/"], check=True)
    print(f"results in {dest}")


@task
def bench_uninstall(ctx):
    c = _conn()
    c.run(f"test -f {SCRIPTS}/uninstall.sh && bash {SCRIPTS}/uninstall.sh || sudo rm -rf {ROOT}")


@task
def bench_unqueue(ctx):
    """Drops runs queued with --after-bench (their wait loops); the running
    benchmark goes on."""
    c = _conn()
    # escaped, so this command line (which has the backslashes) never matches itself
    c.run("pkill -f 'while pgrep -f \\[k\\]vbench-run' && echo 'queued runs dropped' "
          "|| echo 'nothing queued'; pgrep -fa [k]vbench-run || true", warn=True)


@task
def bench_stop(ctx):
    """Stops a run: the chain, run.sh, memtier containers and the server, then
    puts the CPU governor back (run.sh's own cleanup doesn't run when killed)."""
    c = _conn()
    c.run("pkill -f '[k]vbench-run' ; pkill -f '[o]pt/kvbench/scripts/run.sh' ; "
          "docker ps -q --filter ancestor=$(. /opt/kvbench/scripts/versions.env && echo $MEMTIER_IMAGE) "
          "| xargs -r docker kill >/dev/null; sleep 1; "
          f"pkill -f '^{ROOT}/' ; pkill -f '^taskset -c .* {ROOT}/' ; sleep 2; "
          f"pgrep -fa '[k]vbench-run|{ROOT}/' || echo 'nothing left running'", warn=True)
    c.run("for p in /sys/devices/system/cpu/cpufreq/policy*; do "
          "echo powersave | sudo tee $p/scaling_governor >/dev/null; "
          "echo balance_performance | sudo tee $p/energy_performance_preference >/dev/null; done; "
          "echo governor: $(cat /sys/devices/system/cpu/cpufreq/policy0/scaling_governor)")


@task
def bench_build(ctx, ref="HEAD"):
    """Builds HEAD (or a pushed commit: --ref <commit>) on hizir (builder
    image: static musl, cargo-zigbuild, frame pointers) and installs it as
    the `nameokv-dev` variant of run.sh. The bench scripts always come from
    HEAD."""
    c = _conn()
    if c.run("pgrep -f [k]vbench-run", warn=True, hide=True).ok:
        raise SystemExit("a benchmark is running: fab bench-status")
    if ref == "HEAD" and _local("git", "status", "--porcelain", "crates", "Cargo.toml", "Cargo.lock"):
        raise SystemExit("uncommitted server changes: commit them first")
    commit = _ship_scripts(c)
    if ref != "HEAD":
        commit = _local("git", "rev-parse", "--verify", f"{ref}^{{commit}}")
        if not _local("git", "branch", "-r", "--contains", commit):
            raise SystemExit(f"{ref} is not on any pushed branch: push it first")
    with tempfile.NamedTemporaryFile(suffix=".tar") as tar:
        subprocess.run(["git", "archive", "-o", tar.name, commit], check=True)
        c.put(tar.name, f"{ROOT}/src.tar")
    c.run(f"rm -rf {ROOT}/build/src && mkdir -p {ROOT}/build/src {ROOT}/build/target "
          f"&& tar -xf {ROOT}/src.tar -C {ROOT}/build/src && rm {ROOT}/src.tar")
    c.run(f"bash {SCRIPTS}/build.sh {commit}")


@task(help={"variant": "nameokv | nameokv-dev | valkey-io8 | garnet",
            "args": "memtier arguments"})
def bench_perfstat(ctx, variant="nameokv", seconds=10, args="--ratio=1:10 --pipeline=16 -t 10 -c 20"):
    """Cycles, instructions, context switches and system calls per request
    under a memtier load (bench/compare/perfstat.sh); waits for it."""
    c = _conn()
    if c.run("pgrep -f [k]vbench-run", warn=True, hide=True).ok:
        raise SystemExit("a benchmark is running: fab bench-status")
    _ship_scripts(c)
    c.run(f"bash {SCRIPTS}/perfstat.sh {variant} {int(seconds)} {args}")


@task(help={"variant": "nameokv | nameokv-dev | redis-io8",
            "seconds": "how long perf records",
            "args": "memtier arguments for the load",
            "script": "a Lua script to SCRIPT LOAD first (for EVALSHA loads)"})
def bench_profile(ctx, variant="nameokv-dev", seconds=10, args="--ratio=1:10 --pipeline=16 -t 10 -c 20",
                  script=""):
    c = _conn()
    if c.run("pgrep -f [k]vbench-run", warn=True, hide=True).ok:
        raise SystemExit("a benchmark is running: fab bench-status")
    _ship_scripts(c)
    env = f"PRELOAD_SCRIPT={shlex.quote(script)} " if script else ""
    r = c.run(f"{env}bash {SCRIPTS}/profile.sh {variant} {seconds} {args}")
    out = r.stdout.strip().splitlines()[-1].split(": ", 1)[1]
    c.run(f"head -60 {out}/report-self.txt")
