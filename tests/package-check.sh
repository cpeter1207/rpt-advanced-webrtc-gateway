#!/bin/sh
set -eu
name=rpt-advanced-webrtc-gateway
package=$1
test "$(dpkg-deb -f "$package" Package)" = "$name"
test "$(dpkg-deb -f "$package" Version)" = "$(dpkg-parsechangelog -S Version)"
test "$(dpkg-deb -f "$package" Architecture)" = "$(dpkg --print-architecture)"
sh tests/package-dependencies.sh "$package"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
dpkg-deb -x "$package" "$stage"
sh tests/installed.sh "$stage"
case " ${DEB_BUILD_OPTIONS:-} " in
    *' nocheck '*) ;;
    *) WEBRTC_WORKER_UNDER_TEST="$stage/usr/libexec/$name" cargo test --locked --test station -- --test-threads=1 ;;
esac
