#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
output=$root/build/demo-release
mkdir -p "$output/plugins"

for plugin in activity-http activity-remap; do
    artifact="$plugin-0.1.0.jar"
    cp "$root/$plugin/build/libs/$artifact" "$output/plugins/$artifact"
done

http_digest=$(sha256sum "$output/plugins/activity-http-0.1.0.jar" | cut -d ' ' -f 1)
remap_digest=$(sha256sum "$output/plugins/activity-remap-0.1.0.jar" | cut -d ' ' -f 1)
sed -e "s/@HTTP_SHA256@/$http_digest/" -e "s/@REMAP_SHA256@/$remap_digest/" \
    "$root/examples/release-template.yaml" > "$output/release.yaml"
cp "$root/examples/scenario.yaml" "$output/scenario.yaml"
printf '%s\n' "$output/release.yaml"
