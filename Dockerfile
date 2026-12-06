# syntax=docker/dockerfile:1
FROM rust-base AS base
RUN apt-get update --error-on=any \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade --yes --with-new-pkgs --no-install-recommends \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends cmake g++ make pkg-config libssl-dev zlib1g-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

FROM base AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# Invalidate the app fingerprint when the reused target cache is newer than COPY.
RUN --mount=type=cache,id=andruha-ws-cargo,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=andruha-ws-target,target=/app/target,sharing=locked \
    touch src/lib.rs \
    && cargo build --release --locked \
    && install -D target/release/andruha-websocket-gateway /out/andruha-websocket-gateway

RUN <<'SH'
set -eu
root=/runtime-root
mkdir -p "$root/var/lib/dpkg" "$root/tmp"
chmod 1777 "$root/tmp"

copy_runtime_path() {
    mkdir -p "$(dirname "$root$2")"
    cp "$1" "$2" "$root$2"
}

links=$(ldd /out/andruha-websocket-gateway)
libraries=$(printf '%s\n' "$links" | awk '/=> not found/ {bad=1} /=>/ && $3 ~ /^\// {print $3} $1 ~ /^\// {print $1} END {exit bad}')
for library in $libraries; do
    copy_runtime_path -L "$library"
    case "$library" in
        */libcrypto.so.*)
            providers=$(dirname "$(readlink -f "$library")")/ossl-modules
            if [ -d "$providers" ]; then
                copy_runtime_path -a "$providers"
            fi
            ;;
    esac
done
for path in /etc/debian_version /etc/nsswitch.conf /etc/gai.conf \
    /etc/ssl /usr/lib/ssl /usr/share/ca-certificates /usr/local/share/ca-certificates \
    /etc/localtime /usr/share/zoneinfo /usr/share/common-licenses; do
    if [ -e "$path" ]; then
        copy_runtime_path -a "$path"
    fi
done
copy_runtime_path -L /etc/os-release

# Include Debian metadata for files present in the final image.
packages=$(find "$root" \( -type f -o -type l \) -print |
    while IFS= read -r file; do
        source=${file#"$root"}
        resolved=$(readlink -f "$source" || true)
        dpkg-query --search "$source" "$resolved" 2>/dev/null || true
    done | awk -F ': ' 'NF == 2 && $1 !~ /diversion/ {gsub(/, /, "\n", $1); print $1}' | sort -u)
test -n "$packages"
dpkg-query --status $packages > "$root/var/lib/dpkg/status"
for package in $packages; do
    license=/usr/share/doc/${package%%:*}/copyright
    if [ -f "$license" ]; then
        copy_runtime_path -L "$license"
    fi
done
SH

FROM scratch AS runtime
ARG APP_UID
ARG APP_GID
ARG BIND_HOST
ENV HOST=${BIND_HOST}

COPY --from=builder /runtime-root/ /
COPY --from=builder /out/andruha-websocket-gateway /usr/local/bin/
USER ${APP_UID}:${APP_GID}
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
    CMD ["/usr/local/bin/andruha-websocket-gateway", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/andruha-websocket-gateway"]
