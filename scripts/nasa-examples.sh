#!/bin/sh
# Downloads the example alerts NASA publishes and checks that this code reads
# them. They are not copied into this repository, because theirs has no licence.
set -eu
cd "$(dirname "$0")/.."
commit=21b0cbc8acefd16013c993200f855aabe0ca5159
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
curl --silent --show-error --fail --location "https://codeload.github.com/nasa-gcn/gcn-schema/tar.gz/$commit" | tar xz -C "$dir"
mkdir "$dir/examples"
cd "$dir/gcn-schema-$commit/gcn/notices"
find . -name '*.example.json' | while read -r f; do
  cp "$f" "$dir/examples/$(echo "${f#./}" | sed 's|/|__|g')"
done
cd - > /dev/null
NASA_EXAMPLES="$dir/examples" go test ./notice -run TestNASAExamples -count=1 -v
