# Builds NameoKV on the benchmark machine the way the release workflow does
# (static musl, cargo-zigbuild, mimalloc), and carries perf for profiling.
# Used by `fab bench-build` and `fab bench-profile`; nothing lands on the host.
FROM rust:1.94-bookworm
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends linux-perf xz-utils \
    && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL https://ziglang.org/download/0.14.1/zig-x86_64-linux-0.14.1.tar.xz | tar -xJ -C /opt \
    && ln -s /opt/zig-x86_64-linux-0.14.1/zig /usr/local/bin/zig
RUN rustup target add x86_64-unknown-linux-musl && cargo install --locked cargo-zigbuild
