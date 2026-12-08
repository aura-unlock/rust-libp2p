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
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::{Context, Poll, Waker},
};

use futures::{
    StreamExt,
    channel::{
        mpsc,
        oneshot::{self, Sender},
    },
    future::BoxFuture,
    lock::Mutex as FutMutex,
    ready,
    stream::FuturesUnordered,
    task::AtomicWaker,
};
use libp2p_core::muxing::{StreamMuxer, StreamMuxerEvent};
use webrtc::{
    data::data_channel::DataChannel as DetachedDataChannel,
    data_channel::RTCDataChannel,
    peer_connection::{RTCPeerConnection, peer_connection_state::RTCPeerConnectionState},
};

use crate::tokio::{error::Error, stream, stream::Stream};

/// Maximum number of unprocessed data channels.
/// See [`Connection::poll_inbound`].
const MAX_DATA_CHANNELS_IN_FLIGHT: usize = 10;

/// A WebRTC connection, wrapping [`RTCPeerConnection`] and implementing [`StreamMuxer`] trait.
pub struct Connection {
    /// [`RTCPeerConnection`] to the remote peer.
    ///
    /// Uses futures mutex because used in async code (see poll_outbound and poll_close).
    peer_conn: Arc<FutMutex<RTCPeerConnection>>,

    /// Channel onto which incoming data channels are put.
    incoming_data_channels_rx: mpsc::Receiver<Arc<DetachedDataChannel>>,

    /// Future, which, once polled, will result in an outbound stream.
    outbound_fut: Option<BoxFuture<'static, Result<Arc<DetachedDataChannel>, Error>>>,

    /// Future, which, once polled, will result in closing the entire connection.
    close_fut: Option<BoxFuture<'static, Result<(), Error>>>,

    /// A list of futures, which, once completed, signal that a [`Stream`] has been dropped.
    drop_listeners: FuturesUnordered<stream::DropListener>,
    no_drop_listeners_waker: Option<Waker>,

    /// The state of the peer connection, as webrtc-rs last reported it.
    state: Arc<PeerConnectionState>,
}

impl Unpin for Connection {}

/// The state of a peer connection, updated by its state change handler.
///
/// webrtc-rs does not end a connection whose remote is gone: ICE reports `disconnected` after
/// a few seconds without packets and `failed` later, and the peer connection follows, but
/// nothing reaches the [`StreamMuxer`]. A browser whose tab was closed or whose device went
/// off would keep its connection until the idle timeout. [`Connection::poll`] reads this state
/// and fails once the peer connection is `failed` or `closed`, which closes the connection.
/// A `disconnected` peer connection may still recover, so it is left alone: ICE turns it into
/// `failed` after its failed timeout (see `upgrade::setting_engine`).
///
/// The upgrade starts watching before the handshake, so a remote that never answers (or goes
/// away during the handshake) ends the dial or the inbound upgrade as soon as ICE gives up on
/// it, not only when the handshake's own limit runs out (see `upgrade::until_failed`).
pub(crate) struct PeerConnectionState {
    state: AtomicU8,
    waker: AtomicWaker,
}

impl PeerConnectionState {
    /// Registers the handler that keeps the state current. Call it before the remote
    /// description is set, so no change is missed.
    pub(crate) fn watch(rtc_conn: &RTCPeerConnection) -> Arc<Self> {
        let state = Arc::new(Self {
            state: AtomicU8::new(rtc_conn.connection_state() as u8),
            waker: AtomicWaker::new(),
        });
        rtc_conn.on_peer_connection_state_change(Box::new({
            let state = state.clone();
            move |new: RTCPeerConnectionState| {
                tracing::debug!(state=%new, "Peer connection state changed");
                state.state.store(new as u8, Ordering::SeqCst);
                state.waker.wake();
                Box::pin(async {})
            }
        }));
        state
    }

    /// Why the connection is over, if it is; otherwise wakes `cx` on the next change.
    pub(crate) fn poll_ended(&self, cx: &mut Context<'_>) -> Option<Error> {
        self.waker.register(cx.waker());
        match RTCPeerConnectionState::from(self.state.load(Ordering::SeqCst)) {
            state @ (RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed) => {
                Some(Error::Internal(format!("the peer connection is {state}")))
            }
            _ => None,
        }
    }
}

/// The data channels the remote opens, collected from the moment [`IncomingDataChannels::listen`]
/// registered the handler until a [`Connection`] takes them over.
///
/// webrtc-rs accepts a data channel the remote opens even when no handler is registered, and
/// then never reports it. The remote may open its first stream as soon as its side of the Noise
/// handshake is done, which can be before this side has finished its own: the handler must be in
/// place before the handshake starts, or that stream is lost and the remote waits on it until it
/// times out.
pub(crate) struct IncomingDataChannels(mpsc::Receiver<Arc<DetachedDataChannel>>);

impl IncomingDataChannels {
    /// Registers the handler. Call it before the remote can open data channels, i.e. before the
    /// remote description is set.
    pub(crate) async fn listen(rtc_conn: &RTCPeerConnection) -> Self {
        let (data_channel_tx, data_channel_rx) = mpsc::channel(MAX_DATA_CHANNELS_IN_FLIGHT);

        Connection::register_incoming_data_channels_handler(
            rtc_conn,
            Arc::new(FutMutex::new(data_channel_tx)),
        )
        .await;

        Self(data_channel_rx)
    }
}

impl Connection {
    /// Creates a new connection; `incoming` holds the data channels the remote opened before,
    /// `state` the peer connection's state, watched since before the handshake.
    pub(crate) fn new(
        rtc_conn: RTCPeerConnection,
        incoming: IncomingDataChannels,
        state: Arc<PeerConnectionState>,
    ) -> Self {
        Self {
            state,
            peer_conn: Arc::new(FutMutex::new(rtc_conn)),
            incoming_data_channels_rx: incoming.0,
            outbound_fut: None,
            close_fut: None,
            drop_listeners: FuturesUnordered::default(),
            no_drop_listeners_waker: None,
        }
    }

    /// Registers a handler for incoming data channels.
    ///
    /// NOTE: `mpsc::Sender` is wrapped in `Arc` because cloning a raw sender would make the channel
    /// unbounded. "The channel’s capacity is equal to buffer + num-senders. In other words, each
    /// sender gets a guaranteed slot in the channel capacity..."
    /// See <https://docs.rs/futures/latest/futures/channel/mpsc/fn.channel.html>
    async fn register_incoming_data_channels_handler(
        rtc_conn: &RTCPeerConnection,
        tx: Arc<FutMutex<mpsc::Sender<Arc<DetachedDataChannel>>>>,
    ) {
        rtc_conn.on_data_channel(Box::new(move |data_channel: Arc<RTCDataChannel>| {
            tracing::debug!(channel=%data_channel.id(), "Incoming data channel");

            let tx = tx.clone();

            Box::pin(async move {
                data_channel.on_open({
                    let data_channel = data_channel.clone();
                    Box::new(move || {
                        tracing::debug!(channel=%data_channel.id(), "Data channel open");

                        Box::pin(async move {
                            let data_channel = data_channel.clone();
                            let id = data_channel.id();
                            match data_channel.detach().await {
                                Ok(detached) => {
                                    let mut tx = tx.lock().await;
                                    if let Err(e) = tx.try_send(detached.clone()) {
                                        tracing::error!(channel=%id, "Can't send data channel: {}", e);
                                        // We're not accepting data channels fast enough =>
                                        // close this channel.
                                        //
                                        // Ideally we'd refuse to accept a data channel
                                        // during the negotiation process, but it's not
                                        // possible with the current API.
                                        if let Err(e) = detached.close().await {
                                            tracing::error!(
                                                channel=%id,
                                                "Failed to close data channel: {}",
                                                e
                                            );
                                        }
                                    }
                                }
                                Err(e) => {
                                    tracing::error!(channel=%id, "Can't detach data channel: {}", e);
                                }
                            };
                        })
                    })
                });
            })
        }));
    }
}

impl StreamMuxer for Connection {
    type Substream = Stream;
    type Error = Error;

    fn poll_inbound(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::Substream, Self::Error>> {
        match ready!(self.incoming_data_channels_rx.poll_next_unpin(cx)) {
            Some(detached) => {
                tracing::trace!(stream=%detached.stream_identifier(), "Incoming stream");

                let (stream, drop_listener) = Stream::new(detached);
                self.drop_listeners.push(drop_listener);
                if let Some(waker) = self.no_drop_listeners_waker.take() {
                    waker.wake()
                }

                Poll::Ready(Ok(stream))
            }
            None => {
                debug_assert!(
                    false,
                    "Sender-end of channel should be owned by `RTCPeerConnection`"
                );

                // Return `Pending` without registering a waker: If the channel is
                // closed, we don't need to be called anymore.
                Poll::Pending
            }
        }
    }

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StreamMuxerEvent, Self::Error>> {
        // An error here makes the swarm close the connection.
        if let Some(error) = self.state.poll_ended(cx) {
            tracing::debug!("Connection ended: {error}");
            return Poll::Ready(Err(error));
        }
        loop {
            match ready!(self.drop_listeners.poll_next_unpin(cx)) {
                Some(Ok(())) => {}
                Some(Err(e)) => {
                    tracing::debug!("a DropListener failed: {e}")
                }
                None => {
                    self.no_drop_listeners_waker = Some(cx.waker().clone());
                    return Poll::Pending;
                }
            }
        }
    }

    fn poll_outbound(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::Substream, Self::Error>> {
        let peer_conn = self.peer_conn.clone();
        let fut = self.outbound_fut.get_or_insert_with(|| {
            Box::pin(async move {
                let peer_conn = peer_conn.lock().await;

                let data_channel = peer_conn.create_data_channel("", None).await?;

                // No need to hold the lock during the DTLS handshake.
                drop(peer_conn);

                tracing::trace!(channel=%data_channel.id(), "Opening data channel");

                let (tx, rx) = oneshot::channel::<Arc<DetachedDataChannel>>();

                // Wait until the data channel is opened and detach it.
                register_data_channel_open_handler(data_channel, tx).await;

                // Wait until data channel is opened and ready to use
                match rx.await {
                    Ok(detached) => Ok(detached),
                    Err(e) => Err(Error::Internal(e.to_string())),
                }
            })
        });

        match ready!(fut.as_mut().poll(cx)) {
            Ok(detached) => {
                self.outbound_fut = None;

                tracing::trace!(stream=%detached.stream_identifier(), "Outbound stream");

                let (stream, drop_listener) = Stream::new(detached);
                self.drop_listeners.push(drop_listener);
                if let Some(waker) = self.no_drop_listeners_waker.take() {
                    waker.wake()
                }

                Poll::Ready(Ok(stream))
            }
            Err(e) => {
                self.outbound_fut = None;
                Poll::Ready(Err(e))
            }
        }
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        tracing::debug!("Closing connection");

        let peer_conn = self.peer_conn.clone();
        let fut = self.close_fut.get_or_insert_with(|| {
            Box::pin(async move {
                let peer_conn = peer_conn.lock().await;
                peer_conn.close().await?;

                Ok(())
            })
        });

        match ready!(fut.as_mut().poll(cx)) {
            Ok(()) => {
                self.incoming_data_channels_rx.close();
                self.close_fut = None;
                Poll::Ready(Ok(()))
            }
            Err(e) => {
                self.close_fut = None;
                Poll::Ready(Err(e))
            }
        }
    }
}

pub(crate) async fn register_data_channel_open_handler(
    data_channel: Arc<RTCDataChannel>,
    data_channel_tx: Sender<Arc<DetachedDataChannel>>,
) {
    data_channel.on_open({
        let data_channel = data_channel.clone();
        Box::new(move || {
            tracing::debug!(channel=%data_channel.id(), "Data channel open");

            Box::pin(async move {
                let data_channel = data_channel.clone();
                let id = data_channel.id();
                match data_channel.detach().await {
                    Ok(detached) => {
                        if let Err(e) = data_channel_tx.send(detached.clone()) {
                            tracing::error!(channel=%id, "Can't send data channel: {:?}", e);
                            if let Err(e) = detached.close().await {
                                tracing::error!(channel=%id, "Failed to close data channel: {}", e);
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(channel=%id, "Can't detach data channel: {}", e);
                    }
                };
            })
        })
    });
}

#[cfg(test)]
mod tests {
    use std::{
        net::{IpAddr, Ipv4Addr},
        time::Duration,
    };

    use futures::future::poll_fn;
    use webrtc::{
        api::{APIBuilder, setting_engine::SettingEngine},
        data_channel::data_channel_init::RTCDataChannelInit,
        ice::{mdns::MulticastDnsMode, network_type::NetworkType},
        peer_connection::configuration::RTCConfiguration,
    };

    use super::*;

    /// A peer connection that only uses 127.0.0.1 and can detach data channels, as ours do.
    async fn peer() -> RTCPeerConnection {
        peer_with(SettingEngine::default()).await
    }

    /// A [`peer`] that ICE reports `disconnected` after 1 s without packets and `failed` 1 s
    /// later, and that sends consent checks every 200 ms.
    async fn quick_peer() -> RTCPeerConnection {
        let mut se = SettingEngine::default();
        se.set_ice_timeouts(
            Some(Duration::from_secs(1)),
            Some(Duration::from_secs(1)),
            Some(Duration::from_millis(200)),
        );
        peer_with(se).await
    }

    async fn peer_with(mut se: SettingEngine) -> RTCPeerConnection {
        se.detach_data_channels();
        se.set_include_loopback_candidate(true);
        se.set_network_types(vec![NetworkType::Udp4]);
        se.set_ice_multicast_dns_mode(MulticastDnsMode::Disabled);
        se.set_ip_filter(Box::new(|ip| ip == IpAddr::V4(Ipv4Addr::LOCALHOST)));
        APIBuilder::new()
            .with_setting_engine(se)
            .build()
            .new_peer_connection(RTCConfiguration::default())
            .await
            .unwrap()
    }

    /// Offer and answer between two peer connections of this process. Both have the
    /// pre-negotiated channel 0, as for the Noise handshake, so the offer has an SCTP section.
    async fn connect(offerer: &RTCPeerConnection, answerer: &RTCPeerConnection) {
        for pc in [offerer, answerer] {
            pc.create_data_channel(
                "",
                Some(RTCDataChannelInit {
                    negotiated: Some(0),
                    ..RTCDataChannelInit::default()
                }),
            )
            .await
            .unwrap();
        }
        let offer = offerer.create_offer(None).await.unwrap();
        let mut gathered = offerer.gathering_complete_promise().await;
        offerer.set_local_description(offer).await.unwrap();
        let _ = gathered.recv().await;
        answerer
            .set_remote_description(offerer.local_description().await.unwrap())
            .await
            .unwrap();
        let answer = answerer.create_answer(None).await.unwrap();
        let mut gathered = answerer.gathering_complete_promise().await;
        answerer.set_local_description(answer).await.unwrap();
        let _ = gathered.recv().await;
        offerer
            .set_remote_description(answerer.local_description().await.unwrap())
            .await
            .unwrap();
    }

    /// Opens a data channel from `from` and waits until `to` has accepted it (webrtc-rs
    /// reports `on_data_channel_opened` after it offered the channel to the handler, if any).
    async fn open_stream(from: &RTCPeerConnection, to: &RTCPeerConnection) {
        let (tx, rx) = oneshot::channel();
        let tx = std::sync::Mutex::new(Some(tx));
        to.sctp().on_data_channel_opened(Box::new(move |_| {
            if let Some(tx) = tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            Box::pin(async {})
        }));
        from.create_data_channel("", None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(20), rx)
            .await
            .expect("the other side did not accept the data channel")
            .unwrap();
    }

    /// A browser opens its first stream as soon as its side of the Noise handshake is done,
    /// which can be before the server has built its `Connection`. That stream must still
    /// reach `poll_inbound`; webrtc-rs drops a data channel it accepted without a handler.
    #[tokio::test]
    async fn a_stream_opened_before_the_connection_exists_is_not_lost() {
        let (browser, server) = (peer().await, peer().await);
        // Where `upgrade::inbound` and `upgrade::outbound` register it: before the handshake.
        let incoming = IncomingDataChannels::listen(&server).await;
        let state = PeerConnectionState::watch(&server);
        connect(&browser, &server).await;

        // The remote's stream is open (accepted by the server) while the handshake still runs.
        open_stream(&browser, &server).await;
        let mut connection = Connection::new(server, incoming, state);

        let stream = tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| Pin::new(&mut connection).poll_inbound(cx)),
        )
        .await
        .expect("the stream opened before the connection was built never reached it");
        assert!(stream.is_ok());
    }

    /// Waits until ICE and DTLS are up.
    async fn connected(pc: &RTCPeerConnection) {
        tokio::time::timeout(Duration::from_secs(20), async {
            while pc.connection_state() != RTCPeerConnectionState::Connected {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the peer connection did not connect");
    }

    /// A remote that is gone (a closed tab, a phone that went off) ends the connection once
    /// ICE gives up on it, instead of leaving it open until the idle timeout.
    #[tokio::test]
    async fn a_connection_whose_remote_is_gone_ends() {
        let (browser, server) = (quick_peer().await, quick_peer().await);
        let incoming = IncomingDataChannels::listen(&server).await;
        let state = PeerConnectionState::watch(&server);
        connect(&browser, &server).await;
        connected(&server).await;
        let mut connection = Connection::new(server, incoming, state);

        browser.close().await.unwrap();
        let ended = tokio::time::timeout(
            Duration::from_secs(15),
            poll_fn(|cx| Pin::new(&mut connection).poll(cx)),
        )
        .await
        .expect("the connection stayed open after its remote was gone");
        assert!(ended.is_err());
    }

    /// A remote that keeps answering keeps the connection, also with no stream open and
    /// longer than ICE's timeouts.
    #[tokio::test]
    async fn a_connection_whose_remote_is_alive_stays_open() {
        let (browser, server) = (quick_peer().await, quick_peer().await);
        let incoming = IncomingDataChannels::listen(&server).await;
        let state = PeerConnectionState::watch(&server);
        connect(&browser, &server).await;
        connected(&server).await;
        let mut connection = Connection::new(server, incoming, state);

        let polled = tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| Pin::new(&mut connection).poll(cx)),
        )
        .await;
        assert!(polled.is_err(), "the connection ended: {polled:?}");
        drop(browser);
    }
}
