#!/bin/sh
# SPDX-License-Identifier: GPL-2.0-or-later
set -eu
mode=$1 arch=$2 image=$3 cache=$4
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
engine=${RTC_CONTAINER_ENGINE:-docker}
image_id=$("$engine" image inspect --format '{{.Id}}' "$image")
case "$mode" in
    prepare)
        mkdir -p "$cache"
        network=bridge
        offline=false
        ;;
    verify)
        network=none
        offline=true
        ;;
    *) exit 2 ;;
esac
"$engine" run --rm --pull never --network "$network" \
    --env "RPTADV_QUALITY_IMAGE=$image_id" --env CARGO_HOME=/rtc-cargo \
    --env "CARGO_NET_OFFLINE=$offline" --env "RTC_MODE=$mode" --env "RTC_ARCH=$arch" \
    --volume "$root:/workspace" --volume "$cache:/rtc-cargo" --workdir /workspace \
    "$image_id" sh -ec '
        test "$(dpkg --print-architecture)" = "$RTC_ARCH"
        case "$RTC_MODE" in
            prepare)
                make prepare-native
                ;;
            verify)
                test -f /workspace/build/sdk/.ready
                make platform-verify
                if test "$RTC_ARCH" = amd64; then make coverage; fi
                ;;
        esac
    '
