# RPT Advanced WebRTC gateway

This worker handles browser signaling, ICE, TURN, DTLS, Opus and audio timing for
one authenticated station. The station authenticates the browser, selects the
port, enforces live grants and owns the radio graph. Public clients keep using
the controller API. The gateway exposes no HTTP listener.

## Installation

The Debian package installs an inactive socket and a service template. Installing
it leaves existing controller sessions alone. The gateway can be installed
before the station package. Start its socket only once the matching station
client and service account are provisioned; installing the worker does not
install or start a controller. The workstation fixture uses
loopback. The station sends its verified existing ICE bind address and optional
TURN credential name over the authenticated, versioned startup exchange. TURN
secrets stay in the worker credential directory. Installations using TLS TURN
must furnish only the TURN issuer CA named by that credential; never import the
station/API TLS key namespace. Existing custom TLS TURN setups need an
instance-template drop-in (rpt-advanced-webrtc-gateway@.service.d) to
provision the public DER certificate. For an issuer named example-ca in
the TURN credential, the drop-in can contain:

```ini
[Service]
LoadCredential=rpt-advanced.tls.example-ca:/absolute/path/to/turn-ca.der
```

Select the existing issuer name exactly; do not pass a private key, combined
credential bundle, or a wildcard. Missing or malformed certificates cause
startup to fail closed. Keep secrets out of command arguments, logs and unit
environment variables.

The station connects to /run/rpt-advanced-webrtc-gateway.sock. Each accepted
connection starts an isolated worker under a dynamic user. Peer UID and protocol
version checks precede the station handshake. The station sends its incarnation,
active revision and port owners. The worker returns a new incarnation. Session
operations use station-issued browser handles, exact station and ICE generations,
and port-specific listen and transmit permissions. An account change revalidates
only the corresponding browser and port.

## Media and recovery

A negotiated track waits for station admission. The station sends a bounded
install frame followed by SCM_RIGHTS markers on the same connection. A
receive-only route takes one sequenced-packet descriptor for 48 kHz mono PCM.
A transceiver requires `release: true` and takes a Unix release stream before
the PCM descriptor. The release peer must match the control peer's UID and PID.
Both transfers share the original control deadline.

Station egress uses scheduled blocks with original sample positions.
Browser ingress uses bounded PCM and separate key events. The first RTP
observation must precede the 500 ms startup deadline. A 100 ms sample lease
can lapse during packet loss. The gateway discards expired samples and waits
for fresh authorization within the one-second silence limit. Renewing a lease
alone cannot keep a silent talk open. Original packet arrival times travel with
PCM so a delayed dispatch cannot extend the watchdog.

Explicit release and mute close admission. The gateway reports the release
serial, last key token and exclusive PCM end on the release stream. The
station drains audio it already accepted before unkeying. A disconnected
stream retires the attachment. A graph replacement invalidates the previous
endpoint before publishing the successor. The worker acknowledges Ready only
after the admitted endpoint reaches the transport.

The private `routes` reply carries an optional observation for each installed
endpoint. It includes the browser's RTP anchor, Opus input and decoded levels,
sender clock estimate and up to three receiver quality readings. Meter times
use the host monotonic clock so a delayed reply retains the sample's age.
The station checks the session, binding, ICE generation, port owner, descriptor
and graph before publishing any worker data. Native ingress readings stay
with the station. A busy observer can skip an update without delaying audio.

Keep sending station operations while idle. Two seconds without a complete
control exchange ends the worker. The watchdog receives progress reports from
the control loop. When a worker is lost, discard its grants and require new
signaling. Never replay old credentials, offers or queued audio. The station
must continue to enforce the final transmit decision even if the worker stalls.

## Verification

Run make quality and make test on Debian 13 with the matching provider SDKs.
The integration fixture starts a separate executable, checks readiness,
negotiates on loopback and verifies timing, Opus and revocation. The coturn
fixture runs in a private network namespace. See QUALITY.md for the full gate.
