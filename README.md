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
