#!/usr/bin/env bash
# Builds this plugin and publishes it as a GitHub release, with the plugin jar attached, so a
# Modcron server can install and update it from GitHub (Plugins tab, "Install from GitHub").
#
#   ./release.sh                     release the version in pom.xml as tag v<version>
#   ./release.sh --notes-file FILE   use FILE as the release notes (default: GitHub writes them
#                                    from the commits since the last release)
#   ./release.sh --dry-run           build and check everything, then say what would be released
#
# The plugin version, the repository and the rest of the plugin descriptor are read from the
# built jar's manifest, which the build writes from pom.xml: change the version in pom.xml only.
# A version with a pre-release part (1.0.0-rc.1) becomes a GitHub pre-release, which servers do
# not take as the latest release.
#
# Needs Java 26 or newer, Maven, git, unzip and the GitHub CLI (gh), signed in with the right to
# create releases in this repository; and the Node API in the local Maven repository
# (install it from the Releases page of modcron/modcron-node-api). Runs from a clean checkout of main that is pushed.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

DRY_RUN=false
NOTES_FILE=""
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY_RUN=true ;;
    --notes-file) shift; NOTES_FILE="${1:-}"; [ -f "$NOTES_FILE" ] || { echo "No notes file: $NOTES_FILE" >&2; exit 2; } ;;
    -h|--help) sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1 (try --help)" >&2; exit 2 ;;
  esac
  shift
done

say() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
fail() { printf '\n\033[31mrelease.sh: %s\033[0m\n' "$*" >&2; exit 1; }

for tool in java mvn git gh unzip sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || fail "'$tool' is not installed or not on the PATH."
done

# ---- the checkout
[ -z "$(git status --porcelain)" ] || fail "The checkout has changes; commit or stash them first."
BRANCH="$(git rev-parse --abbrev-ref HEAD)"
[ "$BRANCH" = "main" ] || fail "Release from main, not $BRANCH."
git fetch -q origin main
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] \
  || fail "main is not the same as origin/main; pull or push first."
COMMIT="$(git rev-parse HEAD)"

# ---- the Node API this plugin compiles against must be fetchable: today only a machine that has
# installed it has it, so say so plainly instead of Maven's "artifact not found".
NODE_API_WANTED="$(sed -n 's:.*<modcron.node-api.version>\(.*\)</modcron.node-api.version>.*:\1:p' pom.xml | head -1)"
# older poms named it <modcron.version>
[ -n "$NODE_API_WANTED" ] || NODE_API_WANTED="$(sed -n 's:.*<modcron.version>\(.*\)</modcron.version>.*:\1:p' pom.xml | head -1)"
[ -n "$NODE_API_WANTED" ] || fail "pom.xml has no <modcron.node-api.version> property naming the Node API version."
if ! mvn -B -q dependency:get -Dtransitive=false ${NODE_API_REPO:+-DremoteRepositories="$NODE_API_REPO"} \
    -Dartifact="com.modcron:modcron-node-api:$NODE_API_WANTED" >/dev/null 2>&1; then
  fail "The Node API $NODE_API_WANTED (com.modcron:modcron-node-api) cannot be resolved. Install it from the
Releases page of https://github.com/modcron/modcron-node-api (its README says how), or set NODE_API_REPO to a
Maven repository that has it, or set <modcron.node-api.version> in pom.xml to a Node API version you have installed."
fi

# ---- build (with the tests)
say "Building"
mvn -B -q clean verify || fail "The build failed."

# The plugin jar: the one jar in target/ that is not sources, javadoc, tests or shade's original.
mapfile -t JARS < <(ls target/*.jar 2>/dev/null \
  | grep -v -e '/original-' -e '-sources\.jar$' -e '-javadoc\.jar$' -e '-tests\.jar$' || true)
[ "${#JARS[@]}" -eq 1 ] || fail "Expected exactly one plugin jar in target/, found: ${JARS[*]:-none}"
JAR="${JARS[0]}"

# ---- the descriptor, as the server will read it
# (manifest lines longer than 72 bytes continue on the next line after one space)
manifest() {
  unzip -p "$JAR" META-INF/MANIFEST.MF | tr -d '\r' | awk -v k="$1" '
    /^$/ { exit }   # the main attributes end at the first blank line
    /^ / { if (cur == k) val = val substr($0, 2); next }
    { cur = substr($0, 1, index($0, ":") - 1); if (cur == k) val = substr($0, length(k) + 3) }
    END { print val }'
}
ID="$(manifest Modcron-Plugin-Id)"
NAME="$(manifest Modcron-Plugin-Name)"
VERSION="$(manifest Modcron-Plugin-Version)"
NODE_API="$(unzip -p "$JAR" META-INF/modcron/node-api-version 2>/dev/null | tr -d '\r\n ' || true)"
[ -n "$NODE_API" ] || NODE_API="$(manifest Modcron-Node-API-Version)"   # old jars only
REPOSITORY="$(manifest Modcron-Plugin-Repository)"
[ -n "$ID" ] && [ -n "$VERSION" ] && [ -n "$NODE_API" ] \
  || fail "$JAR has no complete plugin descriptor (Modcron-Plugin-Id and -Version in its manifest, and META-INF/modcron/node-api-version)."
[ -n "$REPOSITORY" ] || fail "$JAR names no Modcron-Plugin-Repository; servers refuse a release without it."
case "$VERSION" in *SNAPSHOT*) fail "Version $VERSION is a snapshot; set a release version in pom.xml." ;; esac
[[ "$VERSION" =~ ^[0-9]+(\.[0-9]+){0,3}(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$ ]] \
  || fail "Version '$VERSION' is not a version servers understand (such as 1.2.0 or 1.2.0-rc.1)."

ORIGIN="$(gh repo view --json nameWithOwner -q .nameWithOwner)"
[ "${ORIGIN,,}" = "${REPOSITORY,,}" ] \
  || fail "The jar names repository $REPOSITORY, but this checkout is $ORIGIN; servers would refuse it."

TAG="v$VERSION"
if git ls-remote --exit-code --tags origin "refs/tags/$TAG" >/dev/null 2>&1; then
  fail "Tag $TAG exists already: raise the version in pom.xml."
fi
if gh release view "$TAG" --repo "$REPOSITORY" >/dev/null 2>&1; then
  fail "GitHub release $TAG exists already."
fi

PRERELEASE=()
[[ "$VERSION" == *-* ]] && PRERELEASE=(--prerelease)
NOTES=(--generate-notes)
[ -n "$NOTES_FILE" ] && NOTES=(--notes-file "$NOTES_FILE")
SHA="$(sha256sum "$JAR" | cut -d' ' -f1)"

cat <<EOF

  Plugin:      $NAME ($ID)
  Version:     $VERSION${PRERELEASE:+ (pre-release)}
  Node API:    $NODE_API
  Repository:  $REPOSITORY
  Tag:         $TAG at $COMMIT
  Jar:         $JAR ($(du -h "$JAR" | cut -f1), SHA-256 $SHA)
EOF

if $DRY_RUN; then
  echo
  echo "Dry run: nothing was released."
  exit 0
fi

say "Creating GitHub release $TAG"
gh release create "$TAG" "$JAR" \
  --repo "$REPOSITORY" \
  --target "$COMMIT" \
  --title "$NAME $VERSION" \
  "${NOTES[@]}" \
  ${PRERELEASE[@]+"${PRERELEASE[@]}"}

echo
echo "Released $TAG. Servers that have $ID from $REPOSITORY see the update at their next check."
