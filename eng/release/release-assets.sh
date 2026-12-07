#!/usr/bin/env bash
# Validates the two branded packages and, only when requested by the manual
# GitHub workflow, creates an immutable GitHub release (a prerelease for
# prerelease versions) from those exact bytes and
# pushes them to nuget.org (eng/release/README.md).
set -euo pipefail

readonly PACKAGE_ID='RunicArtifex.DynamicData'
readonly REACTIVE_PACKAGE_ID='RunicArtifex.DynamicData.Reactive'
readonly DEFAULT_PRIMITIVES_VERSION='10.4.1'
# The library target frameworks every package must contain, each with one dependency group.
readonly LIBRARY_FRAMEWORKS='net10.0 net11.0'
readonly BUILD_WORKFLOW_PATH='.github/workflows/ci-build.yml'
readonly GH_BIN="${GH_BIN:-gh}"
readonly DOTNET_BIN="${DOTNET_BIN:-dotnet}"
readonly NUGET_PUSH_SOURCE='https://api.nuget.org/v3/index.json'
NUGET_HELPER="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/nuget.py"
readonly NUGET_HELPER
readonly VERSION_PATTERN='^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'
# GitHub can answer 404 for a tag or release for a few seconds after creating it.
readonly GH_CONSISTENCY_ATTEMPTS=6
readonly GH_CONSISTENCY_DELAY="${RELEASE_GH_RETRY_DELAY:-5}"
TEMP_FILES=()

cleanup() {
  local path
  for path in "${TEMP_FILES[@]}"; do
    rm -f -- "$path"
  done
}
trap cleanup EXIT

die() {
  printf 'release-assets: %s\n' "$*" >&2
  exit 1
}

usage() {
  cat >&2 <<'EOF'
Usage: eng/release/release-assets.sh <command> <package-directory>
       eng/release/release-assets.sh wait-indexed <version>

validate      verifies the exact branded pair and its package metadata.
check         also runs the read-only GitHub checks of publish (source, Build
              run, absent tag and release) without creating anything.
publish       additionally creates a draft GitHub release (a prerelease for
              prerelease versions), uploads and
              downloads the assets byte-for-byte, then publishes that draft.
nuget-check   validates, then checks nuget.org with keyless lookups: package
              globs, ID ownership and already published versions. Pushes nothing.
nuget-push    repeats nuget-check, then pushes each missing package with
              NUGET_API_KEY. Identical published versions are skipped.
wait-indexed  waits until the nuget.org flat container lists both packages.
EOF
  exit 2
}

require_environment() {
  [[ "${GITHUB_REPOSITORY:-}" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] ||
    die 'GITHUB_REPOSITORY must identify the current workflow repository.'
  [[ "${GITHUB_SHA:-}" =~ ^[0-9a-f]{40}$ ]] ||
    die 'GITHUB_SHA must be the 40-character commit being released.'
}

require_tools() {
  command -v python3 >/dev/null || die 'python3 is required to inspect package metadata.'
  command -v cmp >/dev/null || die 'cmp is required to verify uploaded assets.'
}

validate_nuspec() {
  local package="$1"
  local package_id="$2"
  local dependency_id="$3"
  local expected_version="$4"
  local expected_repository="$5"
  local expected_sha="$6"
  local assembly_name="$7"

  python3 - "$package" "$package_id" "$expected_version" "$expected_repository" "$expected_sha" "$dependency_id" "$DEFAULT_PRIMITIVES_VERSION" "$assembly_name" 'LICENSE' "$LIBRARY_FRAMEWORKS" <<'PY'
import sys
import xml.etree.ElementTree as ET
import zipfile

path, package_id, version, repository, sha, dependency_id, dependency_version, assembly_name, license_path, frameworks_text = sys.argv[1:]
frameworks = sorted(frameworks_text.split())

try:
    package = zipfile.ZipFile(path)
except zipfile.BadZipFile as error:
    raise SystemExit(f"invalid nupkg archive: {error}")

nuspec_name = f'{package_id}.nuspec'
required_entries = {
    nuspec_name,
    'README.md',
    'logo.png',
    'LICENSE/LICENSE',
    *(f'lib/{framework}/{assembly_name}.{extension}' for framework in frameworks for extension in ('dll', 'xml')),
}
missing_entries = sorted(required_entries - set(package.namelist()))
if missing_entries:
    raise SystemExit(f"package is missing required content: {', '.join(missing_entries)}")
duplicate_entries = sorted(entry for entry in required_entries if package.namelist().count(entry) != 1)
if duplicate_entries:
    raise SystemExit(f"package repeats required content: {', '.join(duplicate_entries)}")
library_frameworks = {
    entry.split('/')[1]
    for entry in package.namelist()
    if entry.startswith('lib/') and len(entry.split('/')) >= 3 and not entry.endswith('/')
}
if library_frameworks != set(frameworks):
    raise SystemExit(f"package library target frameworks are not exactly {', '.join(frameworks)}: {', '.join(sorted(library_frameworks))}")
try:
    with open(license_path, 'rb') as expected_license:
        if package.read('LICENSE/LICENSE') != expected_license.read():
            raise SystemExit('package license payload does not match the repository LICENSE')
except OSError as error:
    raise SystemExit(f'could not read repository LICENSE: {error}')

try:
    root = ET.fromstring(package.read(nuspec_name))
except (KeyError, ET.ParseError) as error:
    raise SystemExit(f"invalid nuspec XML: {error}")

def local_name(element):
    return element.tag.rsplit('}', 1)[-1]

def one(parent, name):
    matches = [child for child in parent if local_name(child) == name]
    if len(matches) != 1:
        raise SystemExit(f"expected exactly one <{name}> element, found {len(matches)}")
    return matches[0]

metadata = one(root, 'metadata')

def text(name):
    value = (one(metadata, name).text or '').strip()
    if not value:
        raise SystemExit(f"<{name}> must not be empty")
    return value

if text('id') != package_id:
    raise SystemExit(f"package id is not {package_id}")
if text('version') != version:
    raise SystemExit(f"package version is not {version}")
if text('authors') != 'Roland Pheasant, Runic Artifex':
    raise SystemExit('package authors must be "Roland Pheasant, Runic Artifex"')
if any(local_name(child) == 'owners' for child in metadata):
    raise SystemExit('package must not declare <owners>; nuget.org owners come from the account')
if not text('copyright').startswith('Copyright (c) Roland Pheasant 2011-'):
    raise SystemExit('package copyright must retain Roland Pheasant')
for name in ('title', 'description'):
    if not text(name).lower().startswith(('runic artifex fork of dynamicdata for .net 10',
                                          'the runic artifex fork of dynamicdata for .net 10')):
        raise SystemExit(f'package <{name}> must start by naming the Runic Artifex fork of DynamicData for .NET 10')

license_element = one(metadata, 'license')
if license_element.get('type') != 'expression' or (license_element.text or '').strip() != 'MIT':
    raise SystemExit('package license must be the MIT expression')

repository_element = one(metadata, 'repository')
if repository_element.get('type') != 'git':
    raise SystemExit('package repository type must be git')
if repository_element.get('url') != f'https://github.com/{repository}':
    raise SystemExit('package repository URL does not identify the current workflow repository')
if repository_element.get('commit') != sha:
    raise SystemExit('package repository commit does not match GITHUB_SHA')

dependencies = one(metadata, 'dependencies')
groups = [child for child in dependencies if local_name(child) == 'group']
if sorted(group.get('targetFramework') or '' for group in groups) != frameworks:
    raise SystemExit(f"package must contain exactly one dependency group for each of {', '.join(frameworks)}")

for group in groups:
    entries = [child for child in group if local_name(child) == 'dependency']
    if len(entries) != 1:
        raise SystemExit(f"package must contain exactly one runtime dependency for {group.get('targetFramework')}")
    entry = entries[0]
    if entry.get('id') != dependency_id:
        raise SystemExit(f'package dependency is not {dependency_id}')
    if entry.get('version') != dependency_version:
        raise SystemExit(f'package dependency version is not {dependency_version}')
PY
}

PACKAGE_VERSION=''
# 'true' for a SemVer prerelease (a '-' before any build metadata), else 'false'.
RELEASE_PRERELEASE=''
PACKAGE_FILES=()

validate_packages() {
  local package_directory="$1"
  local names=()
  local file

  require_environment
  require_tools
  [[ -d "$package_directory" ]] || die "package directory does not exist: $package_directory"

  while IFS= read -r -d '' file; do
    names+=("$(basename "$file")")
  done < <(find "$package_directory" -maxdepth 1 -type f -name '*.nupkg' -print0 | sort -z)

  (( ${#names[@]} == 2 )) ||
    die "expected exactly two .nupkg files in $package_directory, found ${#names[@]}."

  local base_package=''
  for file in "${names[@]}"; do
    if [[ "$file" == "$PACKAGE_ID".*.nupkg ]] && [[ "$file" != "$REACTIVE_PACKAGE_ID".*.nupkg ]]; then
      [[ -z "$base_package" ]] || die 'found more than one RunicArtifex.DynamicData package.'
      base_package="$file"
    fi
  done
  [[ -n "$base_package" ]] || die 'missing the RunicArtifex.DynamicData package.'

  PACKAGE_VERSION="${base_package#"$PACKAGE_ID".}"
  PACKAGE_VERSION="${PACKAGE_VERSION%.nupkg}"
  [[ "$PACKAGE_VERSION" =~ $VERSION_PATTERN ]] ||
    die "invalid package version in $base_package."
  if [[ "${PACKAGE_VERSION%%+*}" == *-* ]]; then
    RELEASE_PRERELEASE='true'
  else
    RELEASE_PRERELEASE='false'
  fi

  local expected_base="$PACKAGE_ID.$PACKAGE_VERSION.nupkg"
  local expected_reactive="$REACTIVE_PACKAGE_ID.$PACKAGE_VERSION.nupkg"
  [[ -f "$package_directory/$expected_base" ]] || die "missing $expected_base."
  [[ -f "$package_directory/$expected_reactive" ]] || die "missing $expected_reactive."

  local expected
  for expected in "$expected_base" "$expected_reactive"; do
    local found=false
    for file in "${names[@]}"; do
      if [[ "$file" == "$expected" ]]; then
        found=true
        break
      fi
    done
    "$found" || die "unexpected package set; missing exact filename $expected."
  done

  PACKAGE_FILES=("$package_directory/$expected_base" "$package_directory/$expected_reactive")
  validate_nuspec "${PACKAGE_FILES[0]}" "$PACKAGE_ID" 'ReactiveUI.Primitives' "$PACKAGE_VERSION" "$GITHUB_REPOSITORY" "$GITHUB_SHA" 'DynamicData'
  validate_nuspec "${PACKAGE_FILES[1]}" "$REACTIVE_PACKAGE_ID" 'ReactiveUI.Primitives.Reactive' "$PACKAGE_VERSION" "$GITHUB_REPOSITORY" "$GITHUB_SHA" 'DynamicData.Reactive'
}

assert_remote_absent() {
  local kind="$1"
  local endpoint="$2"
  local response
  response="$(mktemp)"
  TEMP_FILES+=("$response")

  if "$GH_BIN" api --silent --include "$endpoint" >"$response" 2>&1; then
    die "$kind already exists; published versions, tags and release assets are immutable."
  fi

  if grep -Eq '^HTTP/[0-9.]+ 404( |$)' "$response"; then
    return
  fi

  cat "$response" >&2
  die "could not determine whether $kind exists; refusing to publish."
}

assert_release_absent() {
  local tag="$1"
  local response
  response="$(mktemp)"
  TEMP_FILES+=("$response")

  if ! "$GH_BIN" api --paginate --slurp "repos/$GITHUB_REPOSITORY/releases?per_page=100" >"$response" 2>&1; then
    cat "$response" >&2
    die 'could not list releases; refusing to publish.'
  fi

  python3 - "$response" "$tag" <<'PY'
import json
import sys

path, tag = sys.argv[1:]
try:
    pages = json.load(open(path, encoding='utf-8'))
except (OSError, json.JSONDecodeError) as error:
    raise SystemExit(f'could not parse release list: {error}')

if not isinstance(pages, list):
    raise SystemExit('release list response is not a page list')
for page in pages:
    if not isinstance(page, list):
        raise SystemExit('release list page is not an array')
    for release in page:
        if isinstance(release, dict) and release.get('tag_name') == tag:
            raise SystemExit(f'release {tag} already exists; release assets are immutable')
PY
}

assert_trusted_workflow_source() {
  [[ "${RELEASE_ALLOW_LOCAL_PUBLISH:-}" == '1' ]] && return

  local default_branch
  default_branch="$("$GH_BIN" api "repos/$GITHUB_REPOSITORY" --jq '.default_branch')" ||
    die 'could not resolve the current repository default branch.'
  [[ "$default_branch" == 'main' && "${GITHUB_REF:-}" == 'refs/heads/main' ]] ||
    die 'manual package release must run from maintained main.'
  [[ "$(git rev-parse HEAD)" == "$GITHUB_SHA" ]] ||
    die 'checked-out source does not match GITHUB_SHA.'
  git diff --quiet --ignore-submodules -- ||
    die 'checked-out source has uncommitted changes.'
  git diff --cached --quiet --ignore-submodules -- ||
    die 'checked-out source has staged changes.'
  [[ -z "$(git ls-files --others --exclude-standard)" ]] ||
    die 'checked-out source has unexpected untracked files.'
}

assert_hosted_build() {
  local runs_json jobs_json run_id
  runs_json="$(mktemp)"
  TEMP_FILES+=("$runs_json")
  if ! "$GH_BIN" api --paginate --slurp \
    "repos/$GITHUB_REPOSITORY/actions/workflows/ci-build.yml/runs?head_sha=$GITHUB_SHA&per_page=100" \
    >"$runs_json" 2>&1; then
    cat "$runs_json" >&2
    die 'could not list completed Build workflow runs; refusing to publish.'
  fi

  run_id="$(python3 - "$runs_json" "$GITHUB_SHA" "$GITHUB_REPOSITORY" "$BUILD_WORKFLOW_PATH" <<'PY'
import json
import sys

path, expected_sha, repository, workflow_path = sys.argv[1:]
try:
    pages = json.load(open(path, encoding='utf-8'))
except (OSError, json.JSONDecodeError) as error:
    raise SystemExit(f'could not parse Build workflow runs: {error}')

runs = []
for page in pages:
    if not isinstance(page, dict) or not isinstance(page.get('workflow_runs'), list):
        raise SystemExit('Build workflow run response has an unexpected page shape')
    for run in page['workflow_runs']:
        if not isinstance(run, dict):
            continue
        path_value = run.get('path')
        head_repository = run.get('head_repository')
        if (run.get('head_sha') == expected_sha and isinstance(head_repository, dict) and
                head_repository.get('full_name') == repository and run.get('head_branch') == 'main' and
                run.get('event') in {'push', 'workflow_dispatch'} and isinstance(path_value, str) and
                (path_value == workflow_path or path_value == f'{workflow_path}@refs/heads/main') and
                isinstance(run.get('id'), int)):
            runs.append(run)

if not runs:
    raise SystemExit('no current Build workflow run exists for GITHUB_SHA')

def ordering(run):
    return (run.get('created_at') or '', run['id'])

latest = max(runs, key=ordering)
if latest.get('status') != 'completed' or latest.get('conclusion') != 'success':
    raise SystemExit('latest current Build workflow run is not completed successfully')
print(latest['id'])
PY
)"

  jobs_json="$(mktemp)"
  TEMP_FILES+=("$jobs_json")
  if ! "$GH_BIN" api --paginate --slurp \
    "repos/$GITHUB_REPOSITORY/actions/runs/$run_id/jobs?filter=all&per_page=100" \
    >"$jobs_json" 2>&1; then
    cat "$jobs_json" >&2
    die 'could not list Build jobs; refusing to publish.'
  fi

  python3 - "$jobs_json" <<'PY'
import json
import sys

path = sys.argv[1]
# Keep in step with the build job's os x primitives matrix in ci-build.yml.
expected = {
    f'build ({os}, {primitives})'
    for os in ('ubuntu-latest', 'windows-latest')
    for primitives in ('10.4.1',)
}
try:
    pages = json.load(open(path, encoding='utf-8'))
except (OSError, json.JSONDecodeError) as error:
    raise SystemExit(f'could not parse Build jobs: {error}')

latest = {}
for page in pages:
    if not isinstance(page, dict) or not isinstance(page.get('jobs'), list):
        raise SystemExit('Build jobs response has an unexpected page shape')
    for job in page['jobs']:
        if not isinstance(job, dict) or job.get('name') not in expected:
            continue
        key = job['name']
        ordering = (job.get('run_attempt') or 0, job.get('completed_at') or '', job.get('id') or 0)
        previous = latest.get(key)
        if previous is None or ordering > previous[0]:
            latest[key] = (ordering, job)

missing = sorted(expected - set(latest))
if missing:
    raise SystemExit(f'Build matrix is missing: {", ".join(missing)}')
failed = sorted(name for name, (_, job) in latest.items() if job.get('conclusion') != 'success')
if failed:
    raise SystemExit(f'latest Build matrix jobs did not succeed: {", ".join(failed)}')
PY
}

# `gh api` for an object this run has just created: retries only HTTP 404, which
# GitHub can return briefly after the write, and prints the successful response.
gh_api_after_write() {
  local response errors attempt
  response="$(mktemp)"
  errors="$(mktemp)"
  TEMP_FILES+=("$response" "$errors")
  for ((attempt = 1; ; attempt++)); do
    if "$GH_BIN" api "$@" >"$response" 2>"$errors"; then
      cat "$response"
      return 0
    fi
    if ((attempt >= GH_CONSISTENCY_ATTEMPTS)) || ! grep -qE 'HTTP 404|404 Not Found' "$errors"; then
      cat "$errors" >&2
      return 1
    fi
    printf 'release-assets: GitHub answered 404 just after the write (attempt %d of %d); retrying in %ss.\n' \
      "$attempt" "$GH_CONSISTENCY_ATTEMPTS" "$GH_CONSISTENCY_DELAY" >&2
    sleep "$GH_CONSISTENCY_DELAY"
  done
}

verify_tag_target() {
  local tag="$1"
  local tag_json
  tag_json="$(mktemp)"
  TEMP_FILES+=("$tag_json")
  gh_api_after_write "repos/$GITHUB_REPOSITORY/git/ref/tags/$tag" >"$tag_json"

  python3 - "$tag_json" "$GITHUB_SHA" <<'PY'
import json
import sys

path, expected_sha = sys.argv[1:]
with open(path, encoding='utf-8') as source:
    reference = json.load(source)
object_ = reference.get('object')
if not isinstance(object_, dict) or object_.get('type') != 'commit' or object_.get('sha') != expected_sha:
    raise SystemExit('created tag does not resolve directly to GITHUB_SHA')
PY
}

create_tag_at_source() {
  local tag="$1"
  "$GH_BIN" api --method POST "repos/$GITHUB_REPOSITORY/git/refs" \
    -f "ref=refs/tags/$tag" \
    -f "sha=$GITHUB_SHA" >/dev/null
  verify_tag_target "$tag"
}

read_release_assets() {
  local release_json="$1"
  local package_one="$2"
  local package_two="$3"
  local expected_sha="$4"

  python3 - "$release_json" "$package_one" "$package_two" "$expected_sha" "$RELEASE_PRERELEASE" <<'PY'
import json
import os
import sys

path, package_one, package_two, expected_sha, prerelease = sys.argv[1:]
with open(path, encoding='utf-8') as source:
    release = json.load(source)

if release.get('draft') is not True:
    raise SystemExit('release is not still a draft during asset verification')
if release.get('prerelease') is not (prerelease == 'true'):
    raise SystemExit(f'release prerelease flag is not {prerelease}')
if release.get('target_commitish') != expected_sha:
    raise SystemExit('draft release target does not match GITHUB_SHA')

expected = {os.path.basename(package_one): package_one, os.path.basename(package_two): package_two}
assets = release.get('assets')
if not isinstance(assets, list) or len(assets) != len(expected):
    raise SystemExit('draft release does not contain exactly the expected package assets')

seen = set()
for asset in assets:
    name = asset.get('name')
    asset_id = asset.get('id')
    if name not in expected or name in seen or not isinstance(asset_id, int):
        raise SystemExit('draft release asset set is not the expected exact package pair')
    if asset.get('size') != os.path.getsize(expected[name]):
        raise SystemExit(f'draft asset size does not match {name}')
    seen.add(name)
    print(f'{asset_id}\t{name}')

if seen != set(expected):
    raise SystemExit('draft release omitted an expected package asset')
PY
}

create_draft() {
  local tag="$1"
  local draft_json
  draft_json="$(mktemp)"
  TEMP_FILES+=("$draft_json")
  "$GH_BIN" api --method POST "repos/$GITHUB_REPOSITORY/releases" \
    -f "tag_name=$tag" \
    -f "target_commitish=$GITHUB_SHA" \
    -f "name=$PACKAGE_VERSION" \
    -F draft=true \
    -F "prerelease=$RELEASE_PRERELEASE" \
    -F generate_release_notes=true >"$draft_json"

  python3 - "$draft_json" "$GITHUB_SHA" "$RELEASE_PRERELEASE" <<'PY'
import json
import sys

path, expected_sha, prerelease = sys.argv[1:]
with open(path, encoding='utf-8') as source:
    draft = json.load(source)
if not isinstance(draft.get('id'), int):
    raise SystemExit('GitHub did not return a draft release id')
if draft.get('draft') is not True or draft.get('prerelease') is not (prerelease == 'true'):
    raise SystemExit(f'GitHub did not create the expected draft (prerelease {prerelease})')
if draft.get('target_commitish') != expected_sha:
    raise SystemExit('draft release target does not match GITHUB_SHA')
print(draft['id'])
PY
}

publish_draft() {
  local release_id="$1"
  gh_api_after_write --method PATCH "repos/$GITHUB_REPOSITORY/releases/$release_id" \
    -F draft=false >/dev/null
}

require_actions() {
  [[ "${GITHUB_ACTIONS:-}" == 'true' || "${RELEASE_ALLOW_LOCAL_PUBLISH:-}" == '1' ]] ||
    die "$1 may run only in GitHub Actions."
}

# Read-only: everything publish requires before it creates the draft.
github_preflight() {
  command -v "$GH_BIN" >/dev/null || die "GitHub CLI not found: $GH_BIN"
  [[ -n "${GH_TOKEN:-${GITHUB_TOKEN:-}}" ]] || die 'GitHub token is required to check or publish a release.'
  assert_trusted_workflow_source
  assert_hosted_build

  local tag="v$PACKAGE_VERSION"
  assert_remote_absent "tag $tag" "repos/$GITHUB_REPOSITORY/git/ref/tags/$tag"
  assert_release_absent "$tag"
}

check_release() {
  validate_packages "$1"
  require_actions check
  github_preflight
  printf 'release-assets: GitHub release v%s (prerelease %s) can be created.\n' "$PACKAGE_VERSION" "$RELEASE_PRERELEASE"
}

publish_packages() {
  local package_directory="$1"
  validate_packages "$package_directory"
  require_actions publish
  github_preflight

  local tag="v$PACKAGE_VERSION"
  local release_id
  release_id="$(create_draft "$tag")"
  "$GH_BIN" release upload "$tag" \
    --repo "$GITHUB_REPOSITORY" \
    "${PACKAGE_FILES[0]}" \
    "${PACKAGE_FILES[1]}"

  local release_json
  release_json="$(mktemp)"
  TEMP_FILES+=("$release_json")
  "$GH_BIN" api "repos/$GITHUB_REPOSITORY/releases/$release_id" >"$release_json"

  local asset_rows asset_id asset_name downloaded
  asset_rows="$(mktemp)"
  TEMP_FILES+=("$asset_rows")
  read_release_assets "$release_json" "${PACKAGE_FILES[0]}" "${PACKAGE_FILES[1]}" "$GITHUB_SHA" >"$asset_rows"
  while IFS=$'\t' read -r asset_id asset_name; do
    downloaded="$(mktemp)"
    TEMP_FILES+=("$downloaded")
    "$GH_BIN" api -H 'Accept: application/octet-stream' \
      "repos/$GITHUB_REPOSITORY/releases/assets/$asset_id" >"$downloaded"
    cmp -s "$package_directory/$asset_name" "$downloaded" ||
      die "uploaded asset bytes do not match $asset_name."
  done <"$asset_rows"

  create_tag_at_source "$tag"
  publish_draft "$release_id"
}

NUGET_PENDING=()

# Keyless lookups only; fills NUGET_PENDING with the packages nuget.org lacks.
nuget_plan() {
  local plan
  plan="$(mktemp)"
  TEMP_FILES+=("$plan")
  python3 "$NUGET_HELPER" plan --plan-file "$plan" "${PACKAGE_FILES[@]}" ||
    die 'nuget.org check failed; nothing was pushed.'
  mapfile -t NUGET_PENDING <"$plan"
}

nuget_check() {
  validate_packages "$1"
  nuget_plan
}

nuget_push() {
  validate_packages "$1"
  require_actions nuget-push
  [[ -n "${NUGET_API_KEY:-}" ]] || die 'NUGET_API_KEY from NuGet/login is required to push.'
  command -v "$DOTNET_BIN" >/dev/null || die "dotnet not found: $DOTNET_BIN"
  nuget_plan

  local package
  for package in "${NUGET_PENDING[@]}"; do
    "$DOTNET_BIN" nuget push "$package" --source "$NUGET_PUSH_SOURCE" --api-key "$NUGET_API_KEY" ||
      die "dotnet nuget push failed for $(basename "$package"); see eng/release/README.md before rerunning."
  done
}

wait_indexed() {
  local version="$1"
  [[ "$version" =~ $VERSION_PATTERN ]] || die "invalid package version: $version"
  python3 "$NUGET_HELPER" wait-indexed \
    --timeout-seconds "${NUGET_WAIT_TIMEOUT_SECONDS:-3600}" \
    --interval-seconds "${NUGET_WAIT_INTERVAL_SECONDS:-30}" \
    "$PACKAGE_ID" "$version" "$REACTIVE_PACKAGE_ID" "$version" ||
    die 'nuget.org does not list both packages yet.'
}

[[ $# -eq 2 ]] || usage
case "$1" in
  validate)
    validate_packages "$2"
    ;;
  check)
    check_release "$2"
    ;;
  publish)
    publish_packages "$2"
    ;;
  nuget-check)
    nuget_check "$2"
    ;;
  nuget-push)
    nuget_push "$2"
    ;;
  wait-indexed)
    wait_indexed "$2"
    ;;
  *)
    usage
    ;;
esac
