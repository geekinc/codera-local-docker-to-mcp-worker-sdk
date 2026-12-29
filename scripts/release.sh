#!/usr/bin/env bash
# Release vX.Y.Z (version from package.json) as a git tag with a built dist/.
#
# main never contains dist/ (it is in .gitignore). The release commit is a
# child of the current origin/main that adds the built dist/; the annotated
# tag points at it. Workers install the tag:
#   npm i github:geekinc/codera-local-docker-to-mcp-worker-sdk#vX.Y.Z
# No build runs at install time (no `prepare` script), so installs work with
# --ignore-scripts and from the GitHub tarball URL too.
#
# Optional env: RELEASE_TRAILER — extra lines appended to the release commit message.
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION="$(node -p "require('./package.json').version")"
TAG="v${VERSION}"
MAJOR="${VERSION%%.*}"

die() { echo "release: $*" >&2; exit 1; }
[ "$(git rev-parse --abbrev-ref HEAD)" = "main" ] || die "run on main"
git diff --quiet && git diff --cached --quiet || die "working tree not clean"
git fetch -q origin main --tags
[ "$(git rev-parse HEAD)" = "$(git rev-parse origin/main)" ] || die "main is not at origin/main"
if git rev-parse -q --verify "refs/tags/${TAG}" >/dev/null; then die "tag ${TAG} exists"; fi

npm ci --no-audit --no-fund
npm run lint
npx tsc --noEmit
npm test
npm run build

git checkout -q --detach
trap 'git checkout -q main' EXIT
git add -f dist
git commit -q -m "chore(release): ${TAG}

Built dist/ for the ${TAG} tag. Not merged into main.
${RELEASE_TRAILER:-}"
git tag -a "${TAG}" -m "Worker SDK ${TAG} — protocol ${MAJOR}.0"
git push origin "refs/tags/${TAG}"
echo "released ${TAG} at $(git rev-parse --short HEAD)"
