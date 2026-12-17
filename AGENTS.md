# WebRTC gateway development

Read QUALITY.md. Preserve the controller project quality baseline. Keep station
authorization, mixing, source time and final transmit admission at the station.
Keep network and control I/O off real-time audio callbacks. Maintain bounded
queues, timed grants and exact session, graph and ICE generation checks.
Never log credentials, signaling bodies, audio or supplied identifiers.
Use private loopback fixtures and avoid changing live appliance settings.
