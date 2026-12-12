#!/bin/sh
set -eu
mkdir -p dist/regions
cc -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared \
  -I/usr/local/include/node native/regionMac.c -o dist/regions/regionMac.node -lcrypto
node --test native/regionMac.test.cjs
