#!/bin/sh
# SPDX-License-Identifier: GPL-2.0-or-later
set -eu
package=$1
deps=$(dpkg-deb -f "$package" Depends)
if printf '%s\n' "$deps" | grep -Eq '(^|[ ,])rpt-advanced([ (,:]|$)'; then
    echo "The passive gateway package must not require the station package" >&2
    exit 1
fi
# Timed spans and ordered key-off require the alpha3 PCM companion tables.
printf '%s\n' "$deps" | grep -Fq 'librptadv-gateway-pcm1 (>= 0.1.0~alpha3-1)'
for dependency in librptadv-jitter-adapter1 librptadv-codec-opus1; do
    printf '%s\n' "$deps" | grep -Fq "$dependency"
done
dpkg-deb -f "$package" Suggests | grep -Fq 'rpt-advanced (>= 0.1.0~alpha30-1)'
