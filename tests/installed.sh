#!/bin/sh
# A package may supply the worker and its inactive units only.
set -eu
root=$1
name=rpt-advanced-webrtc-gateway
multiarch=$(dpkg-architecture -qDEB_HOST_MULTIARCH)
unit=$root/usr/lib/systemd/system/$name
test -x "$root/usr/libexec/$name"
test -f "$unit.socket"
test -f "$unit@.service"
grep -Fx "ExecStart=/usr/libexec/$name rpt-advanced" "$unit@.service"
grep -Fx "Environment=LD_LIBRARY_PATH=/usr/lib/$multiarch/rpt_advanced" "$unit@.service"
test "$(grep -Ec "^ImportCredential=" "$unit@.service")" -eq 1
grep -Fx "ImportCredential=rpt-advanced.turn.*" "$unit@.service"
if grep -Eq "^Environment=RPTADV_WEBRTC_|^LoadCredential(Encrypted)?=" "$unit@.service"; then exit 1; fi
grep -Fx 'StandardInput=socket' "$unit@.service"
grep -Fx 'Type=notify' "$unit@.service"
grep -Fx 'NotifyAccess=main' "$unit@.service"
grep -Fx 'WatchdogSec=20s' "$unit@.service"
grep -Fx 'TimeoutStartSec=75s' "$unit@.service"
grep -Fx 'TimeoutAbortSec=2s' "$unit@.service"
grep -Fx 'TimeoutStopSec=3s' "$unit@.service"
grep -Fx 'DynamicUser=yes' "$unit@.service"
grep -Fx 'Accept=yes' "$unit.socket"
grep -Fx 'SocketUser=rpt-advanced' "$unit.socket"
grep -Fx 'SocketMode=0600' "$unit.socket"
grep -Fx 'MaxConnections=1' "$unit.socket"
grep -Fx 'RemoveOnStop=yes' "$unit.socket"
if grep -Eq '^\[Install\]|^(Wants|Requires|PartOf|Conflicts|BindsTo)=' "$unit"*; then exit 1; fi
test ! -e "$root/etc"
test -z "$(find "$root" -name '*.so' -o -name '*.so.[0-9]*' -o -name rpt-advanced.service)"
if "$root/usr/libexec/$name" </dev/null; then exit 1; fi
