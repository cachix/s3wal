#!/usr/bin/env bash
# Run a benchmark or test command against a fresh, loopback-only RustFS bucket.
set -euo pipefail

if (( $# == 0 )) || [[ $1 == --* ]]; then
    set -- cargo bench --locked --bench wal -- "$@"
fi
command -v rustfs >/dev/null || { echo "rustfs must be on PATH" >&2; exit 1; }
port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
address=127.0.0.1:$port
export S3WAL_TEST_ENDPOINT=http://$address
export AWS_ACCESS_KEY_ID=s3wal-local
AWS_SECRET_ACCESS_KEY=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
export AWS_SECRET_ACCESS_KEY
unset AWS_SESSION_TOKEN

work=$(mktemp -d)
server=
cleanup() {
    if [[ -n ${server:-} ]]; then
        kill "$server" 2>/dev/null || true
        wait "$server" || true
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
mkdir "$work/data"
trace=()
if [[ -n ${S3WAL_RUSTFS_SYNC_TRACE:-} ]]; then
    # Keep one file per thread. -D keeps the server as our direct child
    # so cleanup still stops and waits for it when the benchmark exits.
    command -v strace >/dev/null || { echo "strace must be on PATH" >&2; exit 1; }
    mkdir -- "$S3WAL_RUSTFS_SYNC_TRACE"
    trace=(strace -D -ff -qq --seccomp-bpf -ttt -T
        -o "$(realpath -- "$S3WAL_RUSTFS_SYNC_TRACE")/sync")
    if [[ ${S3WAL_RUSTFS_SYNC_PATHS:-0} == 1 ]]; then
        # Follow temporary files to their published names without tracing data.
        trace+=(-y -s 1024 -e trace=fsync,fdatasync,rename,renameat,unlink)
    else
        trace+=(-e trace=fsync,fdatasync)
    fi
fi
(
    cd "$work"
    exec env -i PATH="$PATH" HOME="$PWD" RUSTFS_CONSOLE_ENABLE=false \
        RUSTFS_ACCESS_KEY="$AWS_ACCESS_KEY_ID" RUSTFS_SECRET_KEY="$AWS_SECRET_ACCESS_KEY" \
        "${trace[@]}" rustfs server --address "$address" --region us-east-1 "$PWD/data"
) >"$work/server.log" 2>&1 &
server=$!

# A signed bucket creation also checks that the S3 API is ready.
if ! curl -q --silent --show-error --fail-with-body --noproxy '*' \
    --retry 15 --retry-connrefused --retry-delay 1 --retry-max-time 20 --max-time 5 \
    --aws-sigv4 aws:amz:us-east-1:s3 --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" \
    -X PUT "$S3WAL_TEST_ENDPOINT/s3wal-tests" >"$work/create.log" 2>&1; then
    echo "Could not create the disposable RustFS bucket" >&2
    cat "$work/create.log" >&2
    exit 1
fi
kill -0 "$server"
rustfs --version | sed -n '1p' >&2
"$@"
