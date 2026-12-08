//! Records the git commit and build target for `--version` and
//! `INFO server`. Builds outside a git checkout (a source tarball, a
//! Docker context without `.git`) can pass `NAMEOKV_GIT_SHA` instead.

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn main() {
    println!("cargo:rerun-if-env-changed=NAMEOKV_GIT_SHA");
    let (sha, dirty) = match std::env::var("NAMEOKV_GIT_SHA") {
        Ok(sha) if !sha.is_empty() => (sha, false),
        _ => {
            let sha = git(&["rev-parse", "--short=8", "HEAD"]).unwrap_or_else(|| "00000000".into());
            let dirty = git(&["status", "--porcelain", "--untracked-files=no"])
                .is_some_and(|s| !s.is_empty());
            // Rebuild when HEAD moves (new commit or checkout).
            if let Some(dir) = git(&["rev-parse", "--git-dir"]) {
                println!("cargo:rerun-if-changed={dir}/HEAD");
                if let Some(head) = git(&["symbolic-ref", "-q", "HEAD"]) {
                    println!("cargo:rerun-if-changed={dir}/{head}");
                }
                println!("cargo:rerun-if-changed={dir}/index");
            }
            (sha, dirty)
        }
    };
    let sha: String = sha.chars().take(8).collect();
    println!("cargo:rustc-env=NAMEOKV_GIT_SHA={sha}");
    println!("cargo:rustc-env=NAMEOKV_GIT_DIRTY={}", dirty as u8);
    println!(
        "cargo:rustc-env=NAMEOKV_TARGET={}",
        std::env::var("TARGET").unwrap_or_default()
    );
}
