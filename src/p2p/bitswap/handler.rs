use std::collections::VecDeque;
use std::task::{Context, Poll};
use std::time::Duration;
use web_time::Instant;

use asynchronous_codec::Framed;
use connexa::prelude::swarm::handler::{
    ConnectionEvent, DialUpgradeError, FullyNegotiatedInbound, FullyNegotiatedOutbound,
    StreamUpgradeError,
};
use connexa::prelude::swarm::{ConnectionHandler, ConnectionHandlerEvent, SubstreamProtocol};
use connexa::prelude::transport::upgrade::ReadyUpgrade;
use connexa::prelude::{Stream, StreamProtocol};
use futures::{SinkExt, StreamExt};

use super::{bitswap_pb, message::BitswapMessage};

const PROTOCOL: StreamProtocol = StreamProtocol::new("/ipfs/bitswap/1.2.0");
/// Default maximum Bitswap wire message size (4 MiB per the Bitswap 1.2.0 specification).
pub(super) const DEFAULT_MAX_BUF_SIZE: usize = 4 * 1024 * 1024;
const MAX_INBOUND_STREAMS: usize = 32;
const MAX_OUTBOX: usize = 256;
const WRITE_ERROR_THRESHOLD: usize = 3;
const WRITE_ERROR_WINDOW: Duration = Duration::from_secs(30);

type Codec = prost_codec::Codec<bitswap_pb::Message>;
type Channel = Framed<Stream, Codec>;

#[derive(Debug)]
pub enum FromBehaviour {
    Send(BitswapMessage),
}

#[derive(Debug)]
pub enum ToBehaviour {
    Ready,
    Unsupported,
    Failed,
    Message(BitswapMessage),
}

enum Outbound {
    None,
    Requested,
    Ready(Box<Channel>),
    Unsupported,
    Failed,
}

enum InboundStream {
    Reading(Channel),
    Closing(Channel),
}

pub struct Handler {
    max_buf_size: usize,
    outbound: Outbound,
    inbound: VecDeque<InboundStream>,
    outbox: VecDeque<BitswapMessage>,
    write_errors: VecDeque<Instant>,
    pending: VecDeque<ToBehaviour>,
}

impl Handler {
    pub fn new(max_buf_size: usize) -> Self {
        Self {
            max_buf_size: max_buf_size.max(1),
            outbound: Outbound::None,
            inbound: VecDeque::new(),
            outbox: VecDeque::new(),
            write_errors: VecDeque::new(),
            pending: VecDeque::new(),
        }
    }

    fn accept_inbound(&mut self, stream: Stream) {
        if self.inbound.len() >= MAX_INBOUND_STREAMS {
            if let Some(pos) = self
                .inbound
                .iter()
                .position(|s| matches!(s, InboundStream::Closing(_)))
            {
                self.inbound.remove(pos);
            } else {
                tracing::debug!(
                    limit = MAX_INBOUND_STREAMS,
                    "evicting least recently active inbound bitswap stream"
                );
                self.inbound.pop_front();
            }
        }
        let framed = Framed::new(stream, Codec::new(self.max_buf_size));
        self.inbound.push_back(InboundStream::Reading(framed));
    }
}

impl Default for Handler {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_BUF_SIZE)
    }
}

fn note_write_error(write_errors: &mut VecDeque<Instant>) -> bool {
    let now = Instant::now();
    while let Some(&front) = write_errors.front() {
        if now.duration_since(front) > WRITE_ERROR_WINDOW {
            write_errors.pop_front();
        } else {
            break;
        }
    }
    write_errors.push_back(now);
    write_errors.len() >= WRITE_ERROR_THRESHOLD
}

impl ConnectionHandler for Handler {
    type FromBehaviour = FromBehaviour;
    type ToBehaviour = ToBehaviour;
    type InboundProtocol = ReadyUpgrade<StreamProtocol>;
    type OutboundProtocol = ReadyUpgrade<StreamProtocol>;
    type InboundOpenInfo = ();
    type OutboundOpenInfo = ();

    fn listen_protocol(&self) -> SubstreamProtocol<Self::InboundProtocol, Self::InboundOpenInfo> {
        SubstreamProtocol::new(ReadyUpgrade::new(PROTOCOL), ())
    }

    fn on_behaviour_event(&mut self, event: Self::FromBehaviour) {
        match event {
            FromBehaviour::Send(message) => {
                if matches!(self.outbound, Outbound::Unsupported | Outbound::Failed) {
                    return;
                }
                if self.outbox.len() >= MAX_OUTBOX {
                    tracing::debug!(
                        limit = MAX_OUTBOX,
                        "dropping oldest queued bitswap message: outbox full"
                    );
                    self.outbox.pop_front();
                }
                self.outbox.push_back(message);
            }
        }
    }

    fn on_connection_event(
        &mut self,
        event: ConnectionEvent<
            Self::InboundProtocol,
            Self::OutboundProtocol,
            Self::InboundOpenInfo,
            Self::OutboundOpenInfo,
        >,
    ) {
        match event {
            ConnectionEvent::FullyNegotiatedInbound(FullyNegotiatedInbound {
                protocol: stream,
                ..
            }) => {
                self.accept_inbound(stream);
            }
            ConnectionEvent::FullyNegotiatedOutbound(FullyNegotiatedOutbound {
                protocol: stream,
                ..
            }) => {
                self.outbound =
                    Outbound::Ready(Box::new(Framed::new(stream, Codec::new(self.max_buf_size))));
                self.pending.push_back(ToBehaviour::Ready);
            }
            ConnectionEvent::DialUpgradeError(DialUpgradeError { error, .. }) => {
                if matches!(error, StreamUpgradeError::NegotiationFailed) {
                    self.outbound = Outbound::Unsupported;
                    self.outbox.clear();
                    self.pending.push_back(ToBehaviour::Unsupported);
                } else {
                    // transient; poll re-requests
                    self.outbound = Outbound::None;
                }
            }
            _ => {}
        }
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<
        ConnectionHandlerEvent<Self::OutboundProtocol, Self::OutboundOpenInfo, Self::ToBehaviour>,
    > {
        if let Some(event) = self.pending.pop_front() {
            return Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(event));
        }

        if matches!(self.outbound, Outbound::None) {
            self.outbound = Outbound::Requested;
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(ReadyUpgrade::new(PROTOCOL), ()),
            });
        }

        let mut stream_broken = false;
        let mut failed_permanently = false;
        if let Outbound::Ready(stream) = &mut self.outbound {
            while !self.outbox.is_empty() {
                match stream.poll_ready_unpin(cx) {
                    Poll::Ready(Ok(())) => {
                        let message = self.outbox.pop_front().expect("non-empty");
                        match message.into_proto() {
                            Ok(proto) => {
                                if let Err(e) = stream.start_send_unpin(proto) {
                                    tracing::debug!(error=%e, "failed to send bitswap message");
                                    stream_broken = true;
                                    failed_permanently = note_write_error(&mut self.write_errors);
                                    break;
                                }
                            }
                            Err(e) => {
                                tracing::debug!(error=%e, "dropping unserializable bitswap message")
                            }
                        }
                    }
                    Poll::Ready(Err(e)) => {
                        tracing::debug!(error=%e, "outbound bitswap stream not ready");
                        stream_broken = true;
                        failed_permanently = note_write_error(&mut self.write_errors);
                        break;
                    }
                    Poll::Pending => break,
                }
            }
            if !stream_broken
                && let Poll::Ready(Err(e)) = stream.poll_flush_unpin(cx)
            {
                tracing::debug!(error=%e, "failed to flush outbound bitswap stream");
                stream_broken = true;
                failed_permanently = note_write_error(&mut self.write_errors);
            }
        }

        if failed_permanently {
            self.outbound = Outbound::Failed;
            self.outbox.clear();
            return Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(ToBehaviour::Failed));
        } else if stream_broken {
            // Transient write/flush failure below threshold: drop the broken stream and open a fresh one.
            self.outbound = Outbound::Requested;
            return Poll::Ready(ConnectionHandlerEvent::OutboundSubstreamRequest {
                protocol: SubstreamProtocol::new(ReadyUpgrade::new(PROTOCOL), ()),
            });
        }

        let mut remaining = self.inbound.len();
        while remaining > 0 {
            remaining -= 1;
            let Some(entry) = self.inbound.pop_front() else {
                break;
            };
            match entry {
                InboundStream::Reading(mut stream) => loop {
                    match stream.poll_next_unpin(cx) {
                        Poll::Ready(Some(Ok(proto))) => match BitswapMessage::from_proto(proto) {
                            Ok(message) => {
                                self.inbound.push_back(InboundStream::Reading(stream));
                                return Poll::Ready(ConnectionHandlerEvent::NotifyBehaviour(
                                    ToBehaviour::Message(message),
                                ));
                            }
                            Err(e) => {
                                tracing::debug!(error=%e, "failed to parse inbound bitswap message");
                            }
                        },
                        Poll::Ready(Some(Err(e))) => {
                            tracing::debug!(error=%e, "inbound bitswap stream read error");
                            if stream.poll_close_unpin(cx).is_pending() {
                                self.inbound.push_back(InboundStream::Closing(stream));
                            }
                            break;
                        }
                        Poll::Ready(None) => {
                            if stream.poll_close_unpin(cx).is_pending() {
                                self.inbound.push_back(InboundStream::Closing(stream));
                            }
                            break;
                        }
                        Poll::Pending => {
                            self.inbound.push_back(InboundStream::Reading(stream));
                            break;
                        }
                    }
                },
                InboundStream::Closing(mut stream) => match stream.poll_close_unpin(cx) {
                    Poll::Ready(res) => {
                        if let Err(e) = res {
                            tracing::debug!(error=%e, "inbound bitswap stream close error");
                        }
                    }
                    Poll::Pending => {
                        self.inbound.push_back(InboundStream::Closing(stream));
                    }
                },
            }
        }

        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p::bitswap::message::BitswapRequest;
    use ipld_core::cid::Cid;
    use multihash_codetable::{Code, MultihashDigest};

    fn sample_message(i: u32) -> BitswapMessage {
        let cid = Cid::new_v1(0x55, Code::Sha2_256.digest(&i.to_le_bytes()));
        BitswapMessage::new(false).add_request(BitswapRequest::have(cid))
    }

    #[test]
    fn default_max_buf_size_matches_bitswap_spec() {
        assert_eq!(DEFAULT_MAX_BUF_SIZE, 4 * 1024 * 1024);
        assert_eq!(Handler::default().max_buf_size, 4 * 1024 * 1024);
        assert_eq!(Handler::new(512 * 1024).max_buf_size, 512 * 1024);
        assert_eq!(Handler::new(0).max_buf_size, 1);
    }

    #[test]
    fn outbox_is_bounded_and_dropped_when_unsupported_or_failed() {
        let mut handler = Handler::default();

        for i in 0..(MAX_OUTBOX as u32 + 10) {
            handler.on_behaviour_event(FromBehaviour::Send(sample_message(i)));
        }
        assert_eq!(handler.outbox.len(), MAX_OUTBOX);

        handler.on_connection_event(ConnectionEvent::DialUpgradeError(DialUpgradeError {
            info: (),
            error: StreamUpgradeError::NegotiationFailed,
        }));
        assert!(matches!(handler.outbound, Outbound::Unsupported));
        assert!(handler.outbox.is_empty());

        // Subsequent sends while Unsupported are ignored.
        handler.on_behaviour_event(FromBehaviour::Send(sample_message(999)));
        assert!(handler.outbox.is_empty());

        // Same for Failed state.
        handler.outbound = Outbound::Failed;
        handler.on_behaviour_event(FromBehaviour::Send(sample_message(1000)));
        assert!(handler.outbox.is_empty());
    }

    #[test]
    fn note_write_error_reaches_threshold() {
        let mut errors = VecDeque::new();
        for _ in 1..WRITE_ERROR_THRESHOLD {
            assert!(!note_write_error(&mut errors));
        }
        assert!(note_write_error(&mut errors));
    }
}
