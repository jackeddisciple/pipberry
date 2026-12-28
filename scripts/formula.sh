#!/usr/bin/env bash
# Usage: scripts/formula.sh <version> <checksums.txt> [url of the archives]
# Prints the Homebrew formula of a release, whose checksums it takes from the
# file that the release workflow signed.
set -euo pipefail

version=${1:?usage: formula.sh <version> <checksums.txt> [url]}
sums=${2:?usage: formula.sh <version> <checksums.txt> [url]}
from=${3:-https://github.com/jackeddisciple/pipberry/releases/download/v$version}
# Homebrew reads the version from the address of a release, but from no other.
stated=
[ $# -lt 3 ] || stated=$'\n'"  version \"$version\""

sum() {
  local sum
  sum=$(awk -v name="$1" '$2 == name {print $1}' "$sums")
  [ ${#sum} -eq 64 ] || { echo "$sums has no checksum of $1" >&2; exit 1; }
  echo "$sum"
}
archive() {
  local name="pipberry_${version}_$1.tar.gz" sum
  sum=$(sum "$name") || exit 1
  printf '      url "%s/%s"\n      sha256 "%s"\n' "$from" "$name" "$sum"
}
bottle() {
  local sum
  sum=$(sum "pipberry-$version.$1.bottle.tar.gz") || exit 1
  printf '    sha256 cellar: :any_skip_relocation, %-13s "%s"\n' "$1:" "$sum"
}
darwin_arm64=$(archive darwin_arm64)
darwin_amd64=$(archive darwin_amd64)
linux_arm64=$(archive linux_arm64)
linux_amd64=$(archive linux_amd64)
bottles="    root_url \"$from\""
for system in arm64_sonoma sonoma arm64_linux x86_64_linux; do
  line=$(bottle $system)
  bottles+=$'\n'$line
done

cat <<FORMULA
class Pipberry < Formula
  desc "Distributed log that lives in object storage and nowhere else"
  homepage "https://jackeddisciple.github.io/pipberry/"$stated
  license "MIT"

  bottle do
$bottles
  end

  on_macos do
    on_arm do
$darwin_arm64
    end
    on_intel do
$darwin_amd64
    end
  end

  on_linux do
    on_arm do
$linux_arm64
    end
    on_intel do
$linux_amd64
    end
  end

  def install
    bin.install "pipberry", "pipberry-verify"
    pkgshare.install "examples"
  end

  test do
    system bin/"pipberry", "sim", "run", "--scenario", "delayed-apply", "--seed", "42", "--dump", "snap"
    system bin/"pipberry", "verify", "snap", "--deep"
  end
end
FORMULA
