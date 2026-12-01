#!/bin/sh
set -eu

# Ubuntu hosted runners can reference either deb822 entries or a local mirror list.
apt_dir=${1:-/etc/apt}
pattern='http://((azure\.archive|archive|security)\.ubuntu\.com/ubuntu)([/[:space:]]|$)'
for source in "$apt_dir"/sources.list "$apt_dir"/sources.list.d/*.list \
              "$apt_dir"/sources.list.d/*.sources "$apt_dir"/apt-mirrors*.txt; do
  [ -f "$source" ] || continue
  if grep -Eq "$pattern" "$source"; then
    sed --follow-symlinks -i -E "s#$pattern#https://\\1\\3#g" "$source"
  fi
done
