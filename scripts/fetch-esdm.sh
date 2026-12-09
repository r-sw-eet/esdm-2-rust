#!/usr/bin/env bash
# Downloads the pinned upstream `esdm` CLI into tools/esdm (gitignored) so the
# lint gate works on a fresh clone with no manual install. The binary is the
# full esdm CLI (`lint` is one of its subcommands); this repo pins the version
# it was built against and verifies the download against an embedded SHA-256.
# Preferred over committing the ~9.5 MB, single-platform binary into git.
#
# Usage:
#   scripts/fetch-esdm.sh                       # fetch into tools/esdm for this OS/arch
#   scripts/fetch-esdm.sh --force               # re-download even if already present
#   ESDM_VERSION=0.13.0 scripts/fetch-esdm.sh   # override the pinned version (no embedded
#                                               #   checksum -> needs ESDM_SKIP_VERIFY=1)
set -euo pipefail

cd "$(dirname "$0")/.."

VERSION="${ESDM_VERSION:-0.15.0}"
VERSION="${VERSION#v}"
BASE_URL="https://esdm.s3.fr-par.scw.cloud"
FORCE=0
[ "${1:-}" = "--force" ] && FORCE=1

# --- resolve platform -------------------------------------------------------
os="$(uname -s)"
arch="$(uname -m)"
case "$os" in
    Linux) os=linux ;;
    Darwin) os=darwin ;;
    MINGW* | MSYS* | CYGWIN*) os=windows ;;
    *)
        echo "fetch-esdm: unsupported OS '$os' - install esdm manually" >&2
        echo "  https://www.esdm.io/getting-started/installing-esdm/" >&2
        exit 1
        ;;
esac
case "$arch" in
    x86_64 | amd64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *)
        echo "fetch-esdm: unsupported architecture '$arch'" >&2
        exit 1
        ;;
esac

asset="esdm-${os}-${arch}"
dest="tools/esdm"
if [ "$os" = windows ]; then
    asset="${asset}.exe"
    dest="tools/esdm.exe"
fi

# --- expected checksum (pinned version only) --------------------------------
sha=""
if [ "$VERSION" = "0.15.0" ]; then
    case "$asset" in
        esdm-linux-amd64) sha=db76e45729e5318023120143356df461dbddfbedf2108111c0d8b7b595f42a84 ;;
        esdm-linux-arm64) sha=5076335000631e8701cf07fc610dcc86c806c7422fd86ad68eea27b212820019 ;;
        esdm-darwin-amd64) sha=b4e0009243fb5ed822fbade6e8f469395227feba95269b1e59afbe33fad14705 ;;
        esdm-darwin-arm64) sha=ea11a2629447b54a8475b67d30d01215b74fc61fe563c4715119c73d6f823f88 ;;
        esdm-windows-amd64.exe) sha=0f82f30bbe73f0c68ec6633851599f3a1cf2c1f1e663cb6815b7b13f6abda5e7 ;;
        esdm-windows-arm64.exe) sha=8cdd0a01f740e4d1833f839ad96865bf202b748c18550659b873ff77a03b39ca ;;
    esac
fi

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d' ' -f1
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | cut -d' ' -f1
    else
        echo "fetch-esdm: need sha256sum or shasum to verify the download" >&2
        exit 1
    fi
}

# --- already present & verified? -------------------------------------------
if [ "$FORCE" -eq 0 ] && [ -x "$dest" ] && [ -n "$sha" ] && [ "$(sha256_of "$dest")" = "$sha" ]; then
    echo "fetch-esdm: $dest already up to date (esdm v$VERSION $os/$arch)"
    exit 0
fi

# --- refuse an unpinned version unless told otherwise -----------------------
if [ -z "$sha" ] && [ "${ESDM_SKIP_VERIFY:-0}" != 1 ]; then
    echo "fetch-esdm: no embedded checksum for esdm v$VERSION/$asset." >&2
    echo "  Use the pinned version (0.15.0), or set ESDM_SKIP_VERIFY=1 to fetch unverified." >&2
    exit 1
fi

# --- download, verify, install ---------------------------------------------
url="$BASE_URL/$VERSION/$asset"
mkdir -p tools
tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

echo "fetch-esdm: downloading $url"
if command -v curl >/dev/null 2>&1; then
    curl -fsSL --retry 3 "$url" -o "$tmp"
elif command -v wget >/dev/null 2>&1; then
    wget -q "$url" -O "$tmp"
else
    echo "fetch-esdm: need curl or wget to download" >&2
    exit 1
fi

if [ -n "$sha" ]; then
    got="$(sha256_of "$tmp")"
    if [ "$got" != "$sha" ]; then
        echo "fetch-esdm: checksum mismatch for $asset" >&2
        echo "  expected $sha" >&2
        echo "  got      $got" >&2
        exit 1
    fi
else
    echo "fetch-esdm: WARNING - downloaded unverified (ESDM_SKIP_VERIFY=1)" >&2
fi

chmod +x "$tmp"
mv "$tmp" "$dest"
trap - EXIT

echo "fetch-esdm: installed esdm v$VERSION ($os/$arch) -> $dest"
"$dest" version 2>/dev/null | head -1 || true
if [ "$os" = windows ]; then
    echo "fetch-esdm: the lint auto-resolver looks for tools/esdm - set ESDM_BIN=$PWD/$dest"
fi
