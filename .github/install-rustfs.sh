#!/usr/bin/env bash
set -euo pipefail

curl --fail --silent --show-error --location --retry 3 --max-time 120 \
  https://github.com/rustfs/rustfs/releases/download/1.0.6/rustfs-linux-x86_64-musl-v1.0.6.zip \
  -o "$RUNNER_TEMP/rustfs.zip"
echo "a4d109a09857c04bf5d11b2cec0fbbf0887819b9392e5d46d7d153dae6a1398f  $RUNNER_TEMP/rustfs.zip" | sha256sum --check
unzip -q "$RUNNER_TEMP/rustfs.zip" rustfs -d "$RUNNER_TEMP/bin"
chmod +x "$RUNNER_TEMP/bin/rustfs"
echo "$RUNNER_TEMP/bin" >> "$GITHUB_PATH"
