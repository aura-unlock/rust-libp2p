# libp2p-webrtc 0.10.0-alpha with webrtc-direct v2 (AURA)

The published `libp2p-webrtc` 0.10.0-alpha crate, plus server-side support for
[webrtc-direct v2](https://github.com/libp2p/specs/blob/master/webrtc/webrtc-direct.md#browser-to-public-server-v2-no-sdp-munging)
(no SDP munging), which Chromium needs since the `WebRTC-NoSdpMangleUfrag` field trial.

AURA uses it through `[patch.crates-io]` until a release of rust-libp2p supports v2.
The change itself is commit `8e34ff33` on branch `webrtc-direct-v2-0.10`
(on top of the commit the crate was published from); the same change is proposed upstream.

A second change registers the handler for the remote's data channels before the handshake
instead of after it (`IncomingDataChannels` in `src/tokio/connection.rs`): webrtc-rs drops a
data channel it accepts while no handler is registered, so a browser that opened its first
stream right after its side of the Noise handshake waited on that stream until it timed out
(aura-unlock/AURA#198). Not proposed upstream yet.

A third change closes a connection whose peer connection is `failed` or `closed`
(`PeerConnectionState` in `src/tokio/connection.rs`), and shortens ICE's failed timeout from
25 s to 10 s (`src/tokio/upgrade.rs`). webrtc-rs reports a remote that went away (a closed
tab, a phone that went off) only through the peer connection's state, which nothing read, so
the connection stayed open until the idle timeout. Now it ends about 15 s after the last
packet from the remote (aura-unlock/AURA#187). Not proposed upstream yet.

A fourth change turns off webrtc-rs's multicast DNS (`set_ice_multicast_dns_mode(Disabled)`
in `setting_engine`, `src/tokio/upgrade.rs`). Its default opened a socket on
`224.0.0.251:5353` for every connection and joined that group on every IPv4 interface, so
each browser connection showed up as an IGMP membership report on the LAN, and the process
read every mDNS packet there. webrtc-direct never uses `.local` candidates
(aura-unlock/AURA#140). Not proposed upstream yet.

A fifth change gives the data channel for the Noise handshake 30 s instead of 10 s to open
(`DATA_CHANNEL_OPEN_TIMEOUT` in `src/tokio/upgrade.rs`): on busy CI runners a live remote
took longer than 10 s and the dial failed (aura-unlock/AURA#321). A dead remote is not held
for those 30 s: the handshake now also ends when the peer connection turns `failed` or
`closed` (`until_failed`), which ICE reports for a remote that does not answer after its
disconnected plus failed timeout (15 s). Before, only the 10 s limit ended that wait, and
the Noise handshake on an open channel has no limit of its own. The state watch now starts
before the handshake and is handed to the `Connection`. Test:
`a_dial_to_a_silent_address_fails_once_ice_gives_up` in `tests/smoke.rs`. Not proposed
upstream yet.

A sixth change names the state of the peer connection, ICE, DTLS and SCTP in the error when
the data channel does not open in time, instead of "see logs". That showed the hang behind
aura-unlock/AURA#321 was not a slow handshake: all four were `connected` and the channel's
open was lost, a race in webrtc-rs 0.17 (webrtc-rs/webrtc#821) that AURA patches in its fork
of `webrtc` (aura-unlock/webrtc, branch `aura/webrtc-0.17.3`).
