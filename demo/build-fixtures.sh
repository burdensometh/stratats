#!/bin/bash
set -euo pipefail
bin=$1
target=$2
mkdir "$target"

for name in tail overlap hybrid; do
  "$bin" init "$target/$name" config/example.conf
  "$bin" append "$target/$name" demo/initial.tsv
done

for name in overlap hybrid; do
  "$bin" flush "$target/$name"
  "$bin" append "$target/$name" demo/late.tsv
  "$bin" flush "$target/$name"
done

"$bin" tick "$target/hybrid" 60000
"$bin" query "$target/tail" raw -20000 20000 'site=north'
"$bin" query "$target/overlap" raw -20000 20000 'site=north'
"$bin" query "$target/hybrid" window -20000 20000 'site=north'
for name in tail overlap hybrid; do
  rm "$target/$name/.stratats.lock"
done
