#!/bin/sh
set -eu
prefix="${ZSTD_PREFIX:-$(brew --prefix zstd)}"
mkdir -p processed/pvldb6_sequence
if [ "$(uname -s)" = Darwin ]; then
    export MACOSX_DEPLOYMENT_TARGET="$(sw_vers -productVersion)"
fi
c++ -std=c++17 -O2 -fPIC -shared code/pvldb6_sequence/scan.cpp \
    "-I$prefix/include" "$prefix/lib/libzstd.a" -o processed/pvldb6_sequence/scan.so
