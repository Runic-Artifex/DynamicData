#!/usr/bin/env bash
# Checks that `dotnet` is the SDK pinned in global.json and has the runtimes both
# target frameworks need: net11.0 runs on the SDK's own .NET 11 runtime, net10.0
# on the .NET 10 runtime CI installs beside it (DOTNET_10_RUNTIME, default 10.0.15).
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
expected_sdk="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["sdk"]["version"])' "$root/global.json")"
expected_runtime="${DOTNET_10_RUNTIME:-10.0.15}"

actual_sdk="$(cd "$root" && dotnet --version)"
[[ "$actual_sdk" == "$expected_sdk" ]] || {
  echo "dotnet uses SDK $actual_sdk, but global.json pins $expected_sdk." >&2
  exit 1
}

runtimes="$(dotnet --list-runtimes)"
printf '%s\n' "$runtimes"
grep -q "^Microsoft.NETCore.App $expected_runtime " <<<"$runtimes" || {
  echo "Microsoft.NETCore.App $expected_runtime is missing; the net10.0 tests run on it." >&2
  exit 1
}
grep -q '^Microsoft.NETCore.App 11\.' <<<"$runtimes" || {
  echo 'No Microsoft.NETCore.App 11.x runtime; the net11.0 tests run on it.' >&2
  exit 1
}
echo "SDK $actual_sdk with .NET $expected_runtime and .NET 11 runtimes."
