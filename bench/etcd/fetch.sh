#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
dir=.tools/etcd
mkdir -p "$dir"
cd "$dir"
v=v3.6.17
base=https://github.com/etcd-io/etcd/releases/download/$v
file=etcd-$v-linux-amd64.tar.gz
hash=5c6365e03d0c81f605458f3f9a115f6daaebca08d1fb42d3ab0f1a38fd30909c
for name in SHA256SUMS "$file"; do
  if [[ ! -s $name ]]; then
    curl --fail --location --proto '=https' --retry 3 --max-time 180 --output "$name.partial" "$base/$name"
    mv "$name.partial" "$name"
  fi
done
grep -E "^$hash[[:space:]]+[*]?$file$" SHA256SUMS
printf '%s  %s\n' "$hash" "$file" | sha256sum -c -
tar -xzf "$file" --strip-components=1 "etcd-$v-linux-amd64/etcd"
./etcd --version
