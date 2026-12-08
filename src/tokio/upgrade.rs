// Copyright 2022 Parity Technologies (UK) Ltd.
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

use std::{
    future::{Future, poll_fn},
    net::SocketAddr,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

use futures::{channel::oneshot, future::Either};
use futures_timer::Delay;
use libp2p_identity as identity;
use libp2p_identity::PeerId;
use libp2p_webrtc_utils::{Fingerprint, noise};
use webrtc::{
    api::{APIBuilder, setting_engine::SettingEngine},
    data::data_channel::DataChannel,
    data_channel::data_channel_init::RTCDataChannelInit,
    dtls_transport::dtls_role::DTLSRole,
    ice::{
        mdns::MulticastDnsMode, network_type::NetworkType, udp_mux::UDPMux,
        udp_network::UDPNetwork,
    },
    peer_connection::{RTCPeerConnection, configuration::RTCConfiguration},
};

use crate::tokio::{
    Connection,
    connection::{IncomingDataChannels, PeerConnectionState},
    error::Error,
    sdp,
    sdp::random_ufrag,
    stream::Stream,
};

/// How long ICE waits without packets from the remote before it reports `disconnected`
/// (webrtc-rs's default).
const ICE_DISCONNECTED_TIMEOUT: Duration = Duration::from_secs(5);
/// How long ICE stays `disconnected` before it reports `failed`, which closes the connection.
/// webrtc-rs's default is 25 s; a remote that sent nothing for 15 s in all is taken as gone.
/// The same sum limits how long ICE may stay `checking` while connecting.
const ICE_FAILED_TIMEOUT: Duration = Duration::from_secs(10);
/// How often ICE sends consent checks to the remote (webrtc-rs's default).
const ICE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(2);
/// How long the data channel for the Noise handshake may take to open once the descriptions
/// are set: ICE, DTLS and SCTP must all be up by then. On a busy host (CI runners with parallel
/// jobs) a live remote took longer than the former 10 s (aura-unlock/AURA#321).
///
/// This limit only ends a remote that answers but is slow or stuck after ICE (DTLS, SCTP). A
/// dead remote is ended by ICE: it reports `failed` once it has been `checking` for
/// ICE_DISCONNECTED_TIMEOUT + ICE_FAILED_TIMEOUT (15 s) without an answer, and the handshake
/// stops at that moment (`until_failed`), well before this limit.
const DATA_CHANNEL_OPEN_TIMEOUT: Duration = Duration::from_secs(30);

/// Creates a new outbound WebRTC connection.
#[allow(clippy::result_large_err)]
pub(crate) async fn outbound(
    addr: SocketAddr,
    config: RTCConfiguration,
    udp_mux: Arc<dyn UDPMux + Send + Sync>,
    client_fingerprint: Fingerprint,
    server_fingerprint: Fingerprint,
    id_keys: identity::Keypair,
) -> Result<(PeerId, Connection), Error> {
    tracing::debug!(address=%addr, "new outbound connection to address");

    let (peer_connection, ufrag) = new_outbound_connection(addr, config, udp_mux).await?;
    // Before the remote can open anything: see `IncomingDataChannels`.
    let incoming = IncomingDataChannels::listen(&peer_connection).await;
    // Before ICE starts, so a failure during the handshake is seen: see `until_failed`.
    let state = PeerConnectionState::watch(&peer_connection);
    let noise_channel_open_rx = create_noise_data_channel(&peer_connection).await?;

    let offer = peer_connection.create_offer(None).await?;
    tracing::debug!(offer=%offer.sdp, "created SDP offer for outbound connection");
    peer_connection.set_local_description(offer).await?;

    let answer = sdp::answer(addr, server_fingerprint, &ufrag);
    tracing::debug!(?answer, "calculated SDP answer for outbound connection");
    peer_connection.set_remote_description(answer).await?; // This will start the gathering of ICE candidates.

    let peer_id = until_failed(&state, async {
        let data_channel =
            await_noise_data_channel_open(&peer_connection, noise_channel_open_rx).await?;
        Ok(noise::outbound(
            id_keys,
            data_channel,
            server_fingerprint,
            client_fingerprint,
        )
        .await?)
    })
    .await?;

    Ok((peer_id, Connection::new(peer_connection, incoming, state)))
}

/// Creates a new inbound WebRTC connection.
#[allow(clippy::result_large_err)]
pub(crate) async fn inbound(
    addr: SocketAddr,
    config: RTCConfiguration,
    udp_mux: Arc<dyn UDPMux + Send + Sync>,
    server_fingerprint: Fingerprint,
    server_ufrag: String,
    client_ufrag: String,
    id_keys: identity::Keypair,
) -> Result<(PeerId, Connection), Error> {
    tracing::debug!(address=%addr, %server_ufrag, %client_ufrag, "new inbound connection from address");

    // v2 (no SDP munging): the client keeps its own ICE credentials and puts its password
    // into our ufrag; we answer with that ufrag as our credentials. v1: the client munged
    // its offer so that both ufrags (and passwords) are the same.
    //
    // Anything without the v2 prefix is handled as v1, also without the `libp2p+webrtc+v1/`
    // prefix the spec asks to require: the listener has always accepted that, and refusing
    // it would break existing dialers.
    let (local_credentials, offer_ufrag, offer_pwd) = match server_ufrag
        .strip_prefix(sdp::V2_PREFIX)
    {
        Some(client_pwd) => {
            if !sdp::is_ice_pwd(client_pwd) {
                return Err(Error::Internal(
                        "webrtc-direct v2: the client password in the ufrag is not a valid ICE password"
                            .into(),
                    ));
            }
            (
                server_ufrag.clone(),
                client_ufrag.clone(),
                client_pwd.to_owned(),
            )
        }
        None => (
            client_ufrag.clone(),
            client_ufrag.clone(),
            client_ufrag.clone(),
        ),
    };

    let peer_connection = new_inbound_connection(addr, config, udp_mux, &local_credentials).await?;
    // Before the remote can open anything: a browser opens its first stream as soon as its side
    // of the Noise handshake is done, possibly before ours is (see `IncomingDataChannels`).
    let incoming = IncomingDataChannels::listen(&peer_connection).await;
    // Before ICE starts, so a failure during the handshake is seen: see `until_failed`.
    let state = PeerConnectionState::watch(&peer_connection);
    let noise_channel_open_rx = create_noise_data_channel(&peer_connection).await?;

    let offer = sdp::offer(addr, &offer_ufrag, &offer_pwd);
    tracing::debug!(?offer, "calculated SDP offer for inbound connection");
    peer_connection.set_remote_description(offer).await?;

    let answer = peer_connection.create_answer(None).await?;
    tracing::debug!(?answer, "created SDP answer for inbound connection");
    peer_connection.set_local_description(answer).await?; // This will start the gathering of ICE candidates.

    let peer_id = until_failed(&state, async {
        let data_channel =
            await_noise_data_channel_open(&peer_connection, noise_channel_open_rx).await?;
        let client_fingerprint = get_remote_fingerprint(&peer_connection).await;
        Ok(noise::inbound(
            id_keys,
            data_channel,
            client_fingerprint,
            server_fingerprint,
        )
        .await?)
    })
    .await?;

    Ok((peer_id, Connection::new(peer_connection, incoming, state)))
}

/// Runs the handshake `fut` until it is done or the peer connection is `failed` or `closed`,
/// whichever comes first.
///
/// Nothing else ends the handshake when the remote is gone: the data channel's open handler
/// keeps its sender, so waiting for the channel would last until DATA_CHANNEL_OPEN_TIMEOUT, and
/// the Noise handshake on an open channel has no limit of its own. ICE reports a remote that
/// does not answer as `failed` (see `setting_engine`), and the peer connection follows.
#[allow(clippy::result_large_err)]
async fn until_failed<T>(
    state: &PeerConnectionState,
    fut: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let failed = poll_fn(|cx| match state.poll_ended(cx) {
        Some(error) => Poll::Ready(error),
        None => Poll::Pending,
    });
    match futures::future::select(pin!(fut), pin!(failed)).await {
        Either::Left((result, _)) => result,
        Either::Right((error, _)) => {
            tracing::debug!(%error, "peer connection ended during the handshake");
            Err(error)
        }
    }
}

#[allow(clippy::result_large_err)]
async fn new_outbound_connection(
    addr: SocketAddr,
    config: RTCConfiguration,
    udp_mux: Arc<dyn UDPMux + Send + Sync>,
) -> Result<(RTCPeerConnection, String), Error> {
    let ufrag = random_ufrag();
    let se = setting_engine(udp_mux, &ufrag, addr);

    let connection = APIBuilder::new()
        .with_setting_engine(se)
        .build()
        .new_peer_connection(config)
        .await?;

    Ok((connection, ufrag))
}

#[allow(clippy::result_large_err)]
async fn new_inbound_connection(
    addr: SocketAddr,
    config: RTCConfiguration,
    udp_mux: Arc<dyn UDPMux + Send + Sync>,
    ufrag: &str,
) -> Result<RTCPeerConnection, Error> {
    let mut se = setting_engine(udp_mux, ufrag, addr);
    {
        se.set_lite(true);
        se.disable_certificate_fingerprint_verification(true);
        // Act as a DTLS server (one which waits for a connection).
        //
        // NOTE: removing this seems to break DTLS setup (both sides send `ClientHello` messages,
        // but none end up responding).
        se.set_answering_dtls_role(DTLSRole::Server)?;
    }

    let connection = APIBuilder::new()
        .with_setting_engine(se)
        .build()
        .new_peer_connection(config)
        .await?;

    Ok(connection)
}

fn setting_engine(
    udp_mux: Arc<dyn UDPMux + Send + Sync>,
    ufrag: &str,
    addr: SocketAddr,
) -> SettingEngine {
    let mut se = SettingEngine::default();

    // Set both ICE user and password to our fingerprint because that's what the client is
    // expecting..
    se.set_ice_credentials(ufrag.to_owned(), ufrag.to_owned());

    se.set_udp_network(UDPNetwork::Muxed(udp_mux.clone()));

    // Allow detaching data channels.
    se.detach_data_channels();

    // No multicast DNS. webrtc-rs's default (`QueryOnly`) opens a socket on 224.0.0.251:5353
    // for every connection and joins that group on every IPv4 interface, so each connection
    // announced an IGMP membership on the LAN and read every mDNS packet there. webrtc-direct
    // never needs it: the remote's candidate comes from the address (outbound) or from its
    // STUN requests (inbound), never from a `.local` name.
    se.set_ice_multicast_dns_mode(MulticastDnsMode::Disabled);

    // A connection whose peer connection fails is closed (see `Connection::poll`). ICE reports
    // `disconnected` after ICE_DISCONNECTED_TIMEOUT without packets from the remote (a live
    // remote sends consent checks every few seconds) and `failed` ICE_FAILED_TIMEOUT later, so a
    // remote that is gone (a closed tab, a device that went off) is noticed after their sum.
    se.set_ice_timeouts(
        Some(ICE_DISCONNECTED_TIMEOUT),
        Some(ICE_FAILED_TIMEOUT),
        Some(ICE_KEEPALIVE_INTERVAL),
    );

    // Set the desired network type.
    //
    // NOTE: if not set, a [`webrtc_ice::agent::Agent`] might pick a wrong local candidate
    // (e.g. IPv6 `[::1]` while dialing an IPv4 `10.11.12.13`).
    let network_type = match addr {
        SocketAddr::V4(_) => NetworkType::Udp4,
        SocketAddr::V6(_) => NetworkType::Udp6,
    };
    se.set_network_types(vec![network_type]);

    // Select only the first address of the local candidates.
    // See https://github.com/libp2p/rust-libp2p/pull/5448#discussion_r2017418520.
    // TODO: remove when https://github.com/webrtc-rs/webrtc/issues/662 gets addressed.
    se.set_ip_filter(Box::new({
        let once = AtomicBool::new(true);
        move |_ip| {
            if once.load(Ordering::Relaxed) {
                once.store(false, Ordering::Relaxed);
                return true;
            }
            false
        }
    }));

    se
}

/// Returns the SHA-256 fingerprint of the remote.
async fn get_remote_fingerprint(conn: &RTCPeerConnection) -> Fingerprint {
    let cert_bytes = conn.sctp().transport().get_remote_certificate().await;

    Fingerprint::from_certificate(&cert_bytes)
}

#[allow(clippy::result_large_err)]
async fn create_noise_data_channel(
    conn: &RTCPeerConnection,
) -> Result<oneshot::Receiver<Arc<DataChannel>>, Error> {
    // NOTE: the data channel w/ `negotiated` flag set to `true` MUST be created on both ends.
    let data_channel = conn
        .create_data_channel(
            "",
            Some(RTCDataChannelInit {
                negotiated: Some(0), // 0 is reserved for the Noise substream
                ..RTCDataChannelInit::default()
            }),
        )
        .await?;

    let (tx, rx) = oneshot::channel::<Arc<DataChannel>>();

    // Wait until the data channel is opened and detach it.
    crate::tokio::connection::register_data_channel_open_handler(data_channel, tx).await;

    Ok(rx)
}

#[allow(clippy::result_large_err)]
async fn await_noise_data_channel_open(
    conn: &RTCPeerConnection,
    rx: oneshot::Receiver<Arc<DataChannel>>,
) -> Result<Stream, Error> {
    let channel = match futures::future::select(rx, Delay::new(DATA_CHANNEL_OPEN_TIMEOUT)).await {
        Either::Left((Ok(channel), _)) => channel,
        Either::Left((Err(_), _)) => {
            return Err(Error::Internal("failed to open data channel".to_owned()));
        }
        Either::Right(((), _)) => {
            // Which step hung: a slow remote and a stuck one look the same otherwise.
            let sctp = conn.sctp();
            return Err(Error::Internal(format!(
                "data channel opening took longer than {} seconds (peer connection {}, ICE {}, \
                 DTLS {}, SCTP {})",
                DATA_CHANNEL_OPEN_TIMEOUT.as_secs(),
                conn.connection_state(),
                conn.ice_connection_state(),
                sctp.transport().state(),
                sctp.state(),
            )));
        }
    };

    let (substream, drop_listener) = Stream::new(channel);
    drop(drop_listener); // Don't care about cancelled substreams during initial handshake.

    Ok(substream)
}
