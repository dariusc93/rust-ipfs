mod handler;
mod message;
mod pb;
mod prefix;
mod session;
mod wantlist;

use std::{
    collections::{HashMap, HashSet, VecDeque, hash_map::Entry},
    fmt::Debug,
    task::{Context, Poll, Waker},
    time::Duration,
};
use web_time::Instant;

use connexa::prelude::{
    Multiaddr, PeerId,
    swarm::{
        ConnectionClosed, ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour,
        NotifyHandler, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm,
        behaviour::ConnectionEstablished, dial_opts::DialOpts,
    },
    transport::Endpoint,
    transport::transport::PortUse,
};
use futures::{FutureExt, StreamExt};
use futures_timer::Delay;
use ipld_core::cid::Cid;

use pollable_map::stream::StreamMap;

mod bitswap_pb {
    pub use super::pb::bitswap_pb::Message;
    pub mod message {
        use super::super::pb::bitswap_pb::message;
        pub use message::{Block, BlockPresence};
    }
}

use self::{
    message::RequestType,
    session::{PeerSession, PeerSessionEvent, ServeBudget},
    wantlist::{Wantlist, WantlistDriver, WantlistEvent},
};
use crate::repo::DefaultStorage;
use crate::repo::Repo;

const CAP_THRESHOLD: usize = 100;
const DEFAULT_PRIORITY: i32 = 1;
const BLOCK_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const BLOCK_TIMER_TICK: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub enum Event {
    NeedBlock { cid: Cid },
    BlockRetrieved { cid: Cid },
    CancelBlock { cid: Cid },
}

#[derive(Debug, Default, Clone, Copy)]
pub struct BitswapStats {
    pub blocks_sent: u64,
    pub bytes_sent: u64,
    pub blocks_received: u64,
    pub bytes_received: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub global_serve_limit: usize,
    pub max_wantlist_entries_per_peer: usize,
    pub max_message_size: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            global_serve_limit: 1024,
            max_wantlist_entries_per_peer: session::DEFAULT_MAX_WANTLIST_ENTRIES_PER_PEER,
            max_message_size: handler::DEFAULT_MAX_BUF_SIZE,
        }
    }
}

pub struct Behaviour {
    events: VecDeque<ToSwarm<Event, THandlerInEvent<Self>>>,
    connections: HashMap<PeerId, HashSet<ConnectionId>>,
    ready_connections: HashMap<PeerId, HashSet<ConnectionId>>,
    failed_connections: HashMap<PeerId, HashSet<ConnectionId>>,
    unsupported: HashSet<PeerId>,
    store: Repo<DefaultStorage>,
    wantlist: Wantlist,
    driver: WantlistDriver,
    sessions: StreamMap<PeerId, PeerSession>,
    budget: ServeBudget,
    max_wantlist_entries_per_peer: usize,
    max_message_size: usize,
    candidates: HashMap<Cid, VecDeque<PeerId>>,
    block_inflight: HashMap<Cid, (PeerId, Instant)>,
    block_timer: Delay,
    waker: Option<Waker>,
}

impl Behaviour {
    pub fn new(store: &Repo<DefaultStorage>, config: Config) -> Self {
        let wantlist = Wantlist::default();
        Self {
            events: VecDeque::new(),
            connections: HashMap::new(),
            ready_connections: HashMap::new(),
            failed_connections: HashMap::new(),
            unsupported: HashSet::new(),
            store: store.clone(),
            driver: WantlistDriver::new(wantlist.clone()),
            wantlist,
            sessions: StreamMap::new(),
            budget: ServeBudget::new(config.global_serve_limit),
            max_wantlist_entries_per_peer: config.max_wantlist_entries_per_peer,
            max_message_size: config.max_message_size.max(1),
            candidates: HashMap::new(),
            block_inflight: HashMap::new(),
            block_timer: Delay::new(BLOCK_TIMER_TICK),
            waker: None,
        }
    }

    fn has_ready_connection(&self, peer: &PeerId) -> bool {
        self.ready_connections
            .get(peer)
            .is_some_and(|conns| !conns.is_empty())
    }

    fn has_usable_connection(&self, peer: &PeerId) -> bool {
        if self.unsupported.contains(peer) {
            return false;
        }
        let Some(conns) = self.connections.get(peer) else {
            return false;
        };
        let failed = self.failed_connections.get(peer);
        conns
            .iter()
            .any(|id| failed.is_none_or(|f| !f.contains(id)))
    }

    fn select_handler(&self, peer: &PeerId) -> Option<NotifyHandler> {
        if let Some(conn_id) = self
            .ready_connections
            .get(peer)
            .and_then(|conns| conns.iter().next().copied())
        {
            return Some(NotifyHandler::One(conn_id));
        }
        let failed = self.failed_connections.get(peer);
        self.connections
            .get(peer)
            .and_then(|conns| {
                conns
                    .iter()
                    .find(|id| failed.is_none_or(|f| !f.contains(id)))
                    .copied()
            })
            .map(NotifyHandler::One)
    }

    fn remove_conn_from(
        map: &mut HashMap<PeerId, HashSet<ConnectionId>>,
        peer_id: PeerId,
        connection_id: ConnectionId,
    ) {
        if let Entry::Occupied(mut entry) = map.entry(peer_id) {
            let set = entry.get_mut();
            set.remove(&connection_id);
            if set.is_empty() {
                entry.remove();
            }
        }
    }

    pub fn get(&mut self, cid: &Cid, providers: &[PeerId], timeout: Option<Duration>) {
        self.gets(vec![*cid], providers, timeout)
    }

    pub fn gets(&mut self, cids: Vec<Cid>, providers: &[PeerId], timeout: Option<Duration>) {
        for cid in &cids {
            self.wantlist
                .want(*cid, RequestType::Have, DEFAULT_PRIORITY, timeout);
        }

        // A target is any peer we can broadcast to right now. Explicit providers that are not yet
        // connected are dialed but do not count until the connection is up.
        let mut have_target = false;
        if providers.is_empty() {
            have_target = self
                .connections
                .keys()
                .any(|peer| self.has_usable_connection(peer));
        } else {
            for peer in providers {
                if self.unsupported.contains(peer) {
                    continue;
                }
                if self.has_usable_connection(peer) {
                    have_target = true;
                } else {
                    self.events.push_back(ToSwarm::Dial {
                        opts: DialOpts::peer_id(*peer).build(),
                    });
                }
            }
        }

        for session in self.sessions.values_mut() {
            session.sync();
        }

        if !have_target {
            for cid in cids {
                self.events
                    .push_back(ToSwarm::GenerateEvent(Event::NeedBlock { cid }));
            }
        }

        self.wake();
    }

    pub fn local_wantlist(&self) -> Vec<Cid> {
        self.wantlist.cids()
    }

    pub fn peer_wantlist(&self, peer_id: PeerId) -> Vec<Cid> {
        self.sessions
            .get(&peer_id)
            .map(|session| session.peer_wantlist())
            .unwrap_or_default()
    }

    // Note: This is called specifically to cancel the request and not just emitting a request
    //       after receiving a request.
    pub fn cancel(&mut self, cid: Cid) {
        if !self.wantlist.cancel(&cid) {
            return;
        }

        self.candidates.remove(&cid);
        self.block_inflight.remove(&cid);
        for session in self.sessions.values_mut() {
            session.sync();
        }

        self.events
            .push_back(ToSwarm::GenerateEvent(Event::CancelBlock { cid }));
        self.wake();
    }

    // Notify connected peers that asked for these blocks that we now have them.
    pub fn notify_new_blocks(&mut self, cid: impl IntoIterator<Item = Cid>) {
        let blocks = cid.into_iter().collect::<Vec<_>>();
        if blocks.is_empty() {
            return;
        }

        for session in self.sessions.values_mut() {
            session.serve_wanted(&blocks);
        }

        self.wake();
    }

    pub fn peers(&self) -> Vec<PeerId> {
        self.sessions.keys().copied().collect()
    }

    pub fn stats(&self) -> BitswapStats {
        let mut stats = BitswapStats::default();
        for session in self.sessions.values() {
            let ledger = session.ledger();
            stats.blocks_sent += ledger.blocks_sent;
            stats.bytes_sent += ledger.bytes_sent;
            stats.blocks_received += ledger.blocks_recv;
            stats.bytes_received += ledger.bytes_recv;
        }
        stats
    }

    fn on_have(&mut self, peer: PeerId, cid: Cid) {
        if !self.wantlist.contains(&cid) {
            return;
        }
        if self.block_inflight.get(&cid).map(|(p, _)| *p) == Some(peer) {
            return;
        }
        let queue = self.candidates.entry(cid).or_default();
        if !queue.contains(&peer) {
            queue.push_back(peer);
        }
        if !self.block_inflight.contains_key(&cid) {
            self.choose_block_source(cid);
        }
    }

    fn on_dont_have(&mut self, peer: PeerId, cid: Cid) {
        if let Some(queue) = self.candidates.get_mut(&cid) {
            queue.retain(|p| *p != peer);
        }
        if self.block_inflight.get(&cid).map(|(p, _)| *p) == Some(peer) {
            self.block_inflight.remove(&cid);
            self.choose_block_source(cid);
        }
    }

    fn choose_block_source(&mut self, cid: Cid) {
        while let Some(peer) = self.candidates.get_mut(&cid).and_then(|q| q.pop_front()) {
            let Some(handler) = self.select_handler(&peer) else {
                continue;
            };
            let Some(session) = self.sessions.get_mut(&peer) else {
                continue;
            };
            let Some(message) = session.request_block(cid) else {
                continue;
            };
            self.block_inflight.insert(cid, (peer, Instant::now()));
            self.events.push_back(ToSwarm::NotifyHandler {
                peer_id: peer,
                handler,
                event: handler::FromBehaviour::Send(message),
            });
            self.wake();
            return;
        }
        self.candidates.remove(&cid);
        self.block_inflight.remove(&cid);
        if self.wantlist.contains(&cid) {
            self.wantlist.rearm_discovery(&cid);
        }
    }

    fn failover_stale(&mut self) {
        let now = Instant::now();
        let stale: Vec<(Cid, PeerId)> = self
            .block_inflight
            .iter()
            .filter(|(_, (_, requested))| now.duration_since(*requested) >= BLOCK_REQUEST_TIMEOUT)
            .map(|(cid, (peer, _))| (*cid, *peer))
            .collect();
        for (cid, peer) in stale {
            self.block_inflight.remove(&cid);
            if let Some(session) = self.sessions.get_mut(&peer) {
                session.reset_block(cid);
            }
            self.choose_block_source(cid);
        }
    }

    fn on_peer_gone(&mut self, peer: PeerId) {
        for queue in self.candidates.values_mut() {
            queue.retain(|p| *p != peer);
        }
        let affected: Vec<Cid> = self
            .block_inflight
            .iter()
            .filter(|(_, (p, _))| *p == peer)
            .map(|(cid, _)| *cid)
            .collect();
        for cid in affected {
            self.block_inflight.remove(&cid);
            self.choose_block_source(cid);
        }
    }

    fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    fn ensure_session(&mut self, peer_id: PeerId) {
        if self.unsupported.contains(&peer_id) || self.sessions.contains_key(&peer_id) {
            return;
        }
        let session = PeerSession::new(
            self.wantlist.clone(),
            self.store.clone(),
            self.budget.clone(),
            self.max_wantlist_entries_per_peer,
        );
        self.sessions.insert(peer_id, session);
        self.wake();
    }

    fn on_connection_established(
        &mut self,
        ConnectionEstablished {
            connection_id,
            peer_id,
            ..
        }: ConnectionEstablished,
    ) {
        self.connections
            .entry(peer_id)
            .or_default()
            .insert(connection_id);
    }

    fn on_connection_close(
        &mut self,
        ConnectionClosed {
            connection_id,
            peer_id,
            remaining_established,
            ..
        }: ConnectionClosed,
    ) {
        Self::remove_conn_from(&mut self.connections, peer_id, connection_id);
        Self::remove_conn_from(&mut self.ready_connections, peer_id, connection_id);
        Self::remove_conn_from(&mut self.failed_connections, peer_id, connection_id);

        if remaining_established == 0 {
            self.connections.remove(&peer_id);
            self.ready_connections.remove(&peer_id);
            self.failed_connections.remove(&peer_id);
            self.sessions.remove(&peer_id);
            self.unsupported.remove(&peer_id);
            self.on_peer_gone(peer_id);
        } else if self.sessions.contains_key(&peer_id) && !self.has_usable_connection(&peer_id) {
            self.sessions.remove(&peer_id);
            self.on_peer_gone(peer_id);
        }
    }
}

impl NetworkBehaviour for Behaviour {
    type ConnectionHandler = handler::Handler;
    type ToSwarm = Event;

    fn handle_pending_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        Ok(())
    }

    fn handle_pending_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: Option<PeerId>,
        _: &[Multiaddr],
        _: Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        Ok(vec![])
    }

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(handler::Handler::new(self.max_message_size))
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(handler::Handler::new(self.max_message_size))
    }

    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        connection_id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        match event {
            handler::ToBehaviour::Ready => {
                if self
                    .connections
                    .get(&peer_id)
                    .is_some_and(|conns| conns.contains(&connection_id))
                {
                    Self::remove_conn_from(&mut self.failed_connections, peer_id, connection_id);
                    self.unsupported.remove(&peer_id);
                    self.ready_connections
                        .entry(peer_id)
                        .or_default()
                        .insert(connection_id);
                    self.ensure_session(peer_id);
                }
            }
            handler::ToBehaviour::Message(message) => {
                self.unsupported.remove(&peer_id);
                self.ensure_session(peer_id);
                if let Some(session) = self.sessions.get_mut(&peer_id) {
                    session.on_message(message);
                }
                self.wake();
            }
            handler::ToBehaviour::Unsupported => {
                Self::remove_conn_from(&mut self.ready_connections, peer_id, connection_id);
                self.failed_connections
                    .entry(peer_id)
                    .or_default()
                    .insert(connection_id);
                if !self.has_usable_connection(&peer_id) {
                    self.unsupported.insert(peer_id);
                    self.sessions.remove(&peer_id);
                    self.on_peer_gone(peer_id);
                }
            }
            handler::ToBehaviour::Failed => {
                Self::remove_conn_from(&mut self.ready_connections, peer_id, connection_id);
                self.failed_connections
                    .entry(peer_id)
                    .or_default()
                    .insert(connection_id);
                if !self.has_ready_connection(&peer_id) {
                    self.sessions.remove(&peer_id);
                    self.on_peer_gone(peer_id);
                }
            }
        }
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match event {
            FromSwarm::ConnectionEstablished(event) => self.on_connection_established(event),
            FromSwarm::ConnectionClosed(event) => self.on_connection_close(event),
            _ => {}
        }
    }

    fn poll(&mut self, ctx: &mut Context) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Some(event) = self.events.pop_front() {
            return Poll::Ready(event);
        } else if self.events.capacity() > CAP_THRESHOLD {
            self.events.shrink_to_fit();
        }

        while let Poll::Ready(Some(event)) = self.driver.poll_next_unpin(ctx) {
            match event {
                WantlistEvent::NeedProviders(cid) => {
                    return Poll::Ready(ToSwarm::GenerateEvent(Event::NeedBlock { cid }));
                }
                WantlistEvent::Expired(cid) => {
                    if self.wantlist.contains(&cid) {
                        continue;
                    }
                    self.candidates.remove(&cid);
                    self.block_inflight.remove(&cid);
                    for session in self.sessions.values_mut() {
                        session.sync();
                    }
                    return Poll::Ready(ToSwarm::GenerateEvent(Event::CancelBlock { cid }));
                }
                WantlistEvent::Rebroadcast => {
                    for session in self.sessions.values_mut() {
                        session.sync();
                    }
                }
            }
        }

        while let Poll::Ready(Some((peer_id, event))) = self.sessions.poll_next_unpin(ctx) {
            match event {
                PeerSessionEvent::Send(message) => {
                    if let Some(handler) = self.select_handler(&peer_id) {
                        return Poll::Ready(ToSwarm::NotifyHandler {
                            peer_id,
                            handler,
                            event: handler::FromBehaviour::Send(message),
                        });
                    }
                }
                PeerSessionEvent::Have(cid) => self.on_have(peer_id, cid),
                PeerSessionEvent::DontHave(cid) => self.on_dont_have(peer_id, cid),
                PeerSessionEvent::Stored(cid) => {
                    self.candidates.remove(&cid);
                    self.block_inflight.remove(&cid);
                    self.wantlist.cancel(&cid);
                    for session in self.sessions.values_mut() {
                        session.sync();
                    }
                    return Poll::Ready(ToSwarm::GenerateEvent(Event::BlockRetrieved { cid }));
                }
                PeerSessionEvent::StoreFailed { cid, error } => {
                    self.candidates.remove(&cid);
                    self.block_inflight.remove(&cid);
                    self.wantlist.cancel(&cid);
                    for session in self.sessions.values_mut() {
                        session.sync();
                    }
                    tracing::error!(%cid, %error, "unable to store block from bitswap");
                    self.store.notify_block_store_failed(cid, error);
                }
            }
        }

        while let Poll::Ready(()) = self.block_timer.poll_unpin(ctx) {
            self.block_timer.reset(BLOCK_TIMER_TICK);
            self.failover_stale();
        }

        if let Some(event) = self.events.pop_front() {
            return Poll::Ready(event);
        }

        self.waker = Some(ctx.waker().clone());

        Poll::Pending
    }
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use crate::{block::BlockCodec, repo::DefaultStorage};
    use connexa::prelude::{
        Multiaddr, PeerId,
        swarm::{NetworkBehaviour, Swarm, SwarmBuilder, SwarmEvent, dial_opts::DialOpts},
        transport::{
            noise,
            transport::{MemoryTransport, Transport},
            upgrade::Version,
            yamux,
        },
    };
    use futures::StreamExt;
    use ipld_core::cid::Cid;
    use multihash_codetable::{Code, MultihashDigest};

    use crate::{Block, repo::Repo};

    fn create_block() -> Block {
        let data = b"hello block\n".to_vec();
        let cid = Cid::new_v1(BlockCodec::Raw.into(), Code::Sha2_256.digest(&data));

        Block::new_unchecked(cid, data)
    }

    async fn wait_on_connection(
        swarm1: &mut Swarm<Behaviour>,
        swarm2: &mut Swarm<Behaviour>,
        peer_id: PeerId,
    ) {
        loop {
            futures::select! {
                event = swarm1.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { peer_id: peer, .. } = event {
                        assert_eq!(peer, peer_id);
                        break;
                    }
                }
                _ = swarm2.next() => {}
            }
        }
    }

    #[tokio::test]
    async fn exchange_blocks() -> anyhow::Result<()> {
        let (_, _, mut swarm1, repo) = build_swarm().await;
        let (peer2, addr2, mut swarm2, repo2) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        repo.put_block(&block).await?;

        let opt = DialOpts::peer_id(peer2)
            .addresses(vec![addr2.clone()])
            .build();

        swarm1.dial(opt)?;

        wait_on_connection(&mut swarm1, &mut swarm2, peer2).await;

        swarm2.behaviour_mut().bitswap.get(&cid, &[], None);

        loop {
            tokio::select! {
                _ = swarm1.next() => {}
                e = swarm2.select_next_some() => {
                    match e {
                        SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::BlockRetrieved { cid: inner_cid })) => {
                            assert_eq!(inner_cid, cid);
                        }
                        SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::CancelBlock { cid: inner_cid })) => {
                            assert_eq!(inner_cid, cid);
                            unreachable!("exchange should not timeout");
                        }
                        _ => {}
                    }
                },
                Ok(true) = repo2.contains(&cid) => {
                    break;
                }
            }
        }

        let b = repo2
            .get_block_now(&cid)
            .await
            .unwrap()
            .expect("block exist");

        assert_eq!(b, block);

        Ok(())
    }

    #[tokio::test]
    async fn notify_swarm() -> anyhow::Result<()> {
        let (_, _, mut swarm1, _) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        swarm1
            .behaviour_mut()
            .bitswap
            .get(&cid, &[], Some(Duration::from_millis(500)));

        let mut notified_counter = 0;

        loop {
            tokio::select! {
                e = swarm1.select_next_some() => {
                    match e {
                        SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::NeedBlock { cid: inner_cid })) => {
                            assert_eq!(inner_cid, cid);
                            notified_counter += 1;
                        }
                        SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::CancelBlock { cid: inner_cid })) => {
                            assert_eq!(inner_cid, cid);
                            unreachable!()
                        }
                        _ => {}
                    }
                },
            }

            if notified_counter == 2 {
                break;
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn bitswap_timeout() -> anyhow::Result<()> {
        let (_, _, mut swarm1, _) = build_swarm().await;
        let (peer2, addr2, mut swarm2, _) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        let opt = DialOpts::peer_id(peer2)
            .addresses(vec![addr2.clone()])
            .build();

        swarm1.dial(opt)?;

        wait_on_connection(&mut swarm1, &mut swarm2, peer2).await;

        swarm2
            .behaviour_mut()
            .bitswap
            .get(&cid, &[], Some(Duration::from_millis(150)));

        loop {
            tokio::select! {
                _ = swarm1.next() => {}
                e = swarm2.select_next_some() => {
                    if let SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::CancelBlock { cid: inner_cid })) = e {
                        assert_eq!(inner_cid, cid);
                        break;
                    }
                },
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn exchange_blocks_with_explicit_peer() -> anyhow::Result<()> {
        let (peer1, _, mut swarm1, repo) = build_swarm().await;
        let (peer2, addr2, mut swarm2, repo2) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        repo.put_block(&block).await?;

        let opt = DialOpts::peer_id(peer2)
            .addresses(vec![addr2.clone()])
            .build();

        swarm1.dial(opt)?;

        wait_on_connection(&mut swarm1, &mut swarm2, peer2).await;

        swarm2.behaviour_mut().bitswap.get(&cid, &[peer1], None);

        loop {
            tokio::select! {
                _ = swarm1.next() => {}
                e = swarm2.select_next_some() => {
                    if let SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::BlockRetrieved { cid: inner_cid })) = e {
                        assert_eq!(inner_cid, cid);
                    }
                },
                Ok(true) = repo2.contains(&cid) => {
                    break;
                }
            }
        }

        let b = repo2
            .get_block_now(&cid)
            .await
            .unwrap()
            .expect("block exist");

        assert_eq!(b, block);

        Ok(())
    }

    #[tokio::test]
    async fn notify_after_block_exchange() -> anyhow::Result<()> {
        let (peer1, _, mut swarm1, repo) = build_swarm().await;
        let (peer2, addr2, mut swarm2, _) = build_swarm().await;
        let (peer3, addr3, mut swarm3, repo3) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        repo.put_block(&block).await?;

        let opt = DialOpts::peer_id(peer2)
            .addresses(vec![addr2.clone()])
            .build();
        swarm1.dial(opt)?;

        let opt = DialOpts::peer_id(peer3)
            .addresses(vec![addr3.clone()])
            .build();

        swarm2.dial(opt)?;
        let mut peer_1_connected = false;
        let mut peer_2_connected = false;
        let mut peer_3_connected = false;

        loop {
            futures::select! {
                event = swarm1.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { .. } = event {
                        peer_1_connected = true;
                    }
                }
                event = swarm2.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { peer_id, .. } = event
                        && peer_id == peer1
                    {
                        peer_2_connected = true;
                    }
                }

                event = swarm3.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { peer_id, .. } = event {
                        assert_eq!(peer_id, peer2);
                        peer_3_connected = true;
                    }
                }
            }
            if peer_1_connected && peer_2_connected && peer_3_connected {
                break;
            }
        }
        swarm2.behaviour_mut().bitswap.get(&cid, &[peer1], None);
        swarm3.behaviour_mut().bitswap.get(&cid, &[], None);

        loop {
            tokio::select! {
                _ = swarm1.next() => {}
                e = swarm2.select_next_some() => {
                    if let SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::BlockRetrieved { cid: inner_cid })) = e {
                        assert_eq!(inner_cid, cid);
                        swarm2.behaviour_mut().bitswap.notify_new_blocks(std::iter::once(cid));
                    }
                },
                e = swarm3.select_next_some() => {
                    if let SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::BlockRetrieved { cid: inner_cid })) = e {
                        assert_eq!(inner_cid, cid);
                        break;
                    }
                },
            }
        }

        let b = repo3
            .get_block_now(&cid)
            .await
            .unwrap()
            .expect("block exist");

        assert_eq!(b, block);

        Ok(())
    }

    #[tokio::test]
    async fn cancel_block_exchange() -> anyhow::Result<()> {
        let (_, _, mut swarm1, _) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        swarm1.behaviour_mut().bitswap.get(&cid, &[], None);
        swarm1.behaviour_mut().bitswap.cancel(cid);

        loop {
            tokio::select! {
                e = swarm1.select_next_some() => {
                    if let SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::CancelBlock { cid: inner_cid })) = e {
                        assert_eq!(inner_cid, cid);
                        break;
                    }
                },
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn local_wantlist() -> anyhow::Result<()> {
        let (_, _, mut swarm1, _) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        swarm1.behaviour_mut().bitswap.get(&cid, &[], None);

        let list = swarm1.behaviour().bitswap.local_wantlist();

        assert_eq!(list[0], cid);

        Ok(())
    }

    #[tokio::test]
    async fn peer_wantlist() -> anyhow::Result<()> {
        let (peer1, _, mut swarm1, _) = build_swarm().await;
        let (peer2, addr2, mut swarm2, _) = build_swarm().await;

        let block = create_block();

        let cid = *block.cid();

        let opt = DialOpts::peer_id(peer2)
            .addresses(vec![addr2.clone()])
            .build();
        swarm1.dial(opt)?;

        let mut peer_1_connected = false;
        let mut peer_2_connected = false;

        loop {
            futures::select! {
                event = swarm1.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { .. } = event {
                        peer_1_connected = true;
                    }
                }
                event = swarm2.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { peer_id, .. } = event
                        && peer_id == peer1
                    {
                        peer_2_connected = true;
                    }
                }
            }
            if peer_1_connected && peer_2_connected {
                break;
            }
        }
        swarm2.behaviour_mut().bitswap.get(&cid, &[peer1], None);

        loop {
            tokio::select! {
                _ = swarm1.next() => {}
                e = swarm2.select_next_some() => {
                    if let SwarmEvent::Behaviour(BehaviourEvent::Bitswap(super::Event::NeedBlock { cid: inner_cid })) = e {
                        assert_eq!(inner_cid, cid);
                        break;
                    }
                },
            }
        }

        let list = swarm1.behaviour().bitswap.peer_wantlist(peer2);
        assert_eq!(list[0], cid);

        Ok(())
    }

    #[tokio::test]
    async fn single_block_fetch_across_seeders() -> anyhow::Result<()> {
        let (peer_a, addr_a, mut swarm_a, repo_a) = build_swarm().await;
        let (peer_b, addr_b, mut swarm_b, repo_b) = build_swarm().await;
        let (_, _, mut swarm_f, repo_f) = build_swarm().await;

        let block = create_block();
        let cid = *block.cid();
        repo_a.put_block(&block).await?;
        repo_b.put_block(&block).await?;

        swarm_f.dial(DialOpts::peer_id(peer_a).addresses(vec![addr_a]).build())?;
        swarm_f.dial(DialOpts::peer_id(peer_b).addresses(vec![addr_b]).build())?;

        let mut connected = std::collections::HashSet::new();
        while connected.len() < 2 {
            tokio::select! {
                _ = swarm_a.next() => {}
                _ = swarm_b.next() => {}
                e = swarm_f.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { peer_id, .. } = e {
                        connected.insert(peer_id);
                    }
                }
            }
        }

        swarm_f.behaviour_mut().bitswap.get(&cid, &[], None);

        loop {
            tokio::select! {
                _ = swarm_a.next() => {}
                _ = swarm_b.next() => {}
                _ = swarm_f.next() => {}
                Ok(true) = repo_f.contains(&cid) => break,
            }
        }

        let settle = tokio::time::sleep(Duration::from_millis(300));
        tokio::pin!(settle);
        loop {
            tokio::select! {
                _ = swarm_a.next() => {}
                _ = swarm_b.next() => {}
                _ = swarm_f.next() => {}
                _ = &mut settle => break,
            }
        }

        let sent = swarm_a.behaviour().bitswap.stats().blocks_sent
            + swarm_b.behaviour().bitswap.stats().blocks_sent;
        assert_eq!(sent, 1, "exactly one seeder should send the block");
        assert_eq!(swarm_f.behaviour().bitswap.stats().blocks_received, 1);

        Ok(())
    }

    #[tokio::test]
    async fn ledger_counts_transfers() -> anyhow::Result<()> {
        let (peer_a, addr_a, mut swarm_a, repo_a) = build_swarm().await;
        let (_, _, mut swarm_f, repo_f) = build_swarm().await;

        let block = create_block();
        let cid = *block.cid();
        let len = block.data().len() as u64;
        repo_a.put_block(&block).await?;

        swarm_f.dial(DialOpts::peer_id(peer_a).addresses(vec![addr_a]).build())?;
        wait_on_connection(&mut swarm_f, &mut swarm_a, peer_a).await;

        swarm_f.behaviour_mut().bitswap.get(&cid, &[], None);

        loop {
            tokio::select! {
                _ = swarm_a.next() => {}
                _ = swarm_f.next() => {}
                Ok(true) = repo_f.contains(&cid) => break,
            }
        }

        let seeder = swarm_a.behaviour().bitswap.stats();
        assert_eq!(seeder.blocks_sent, 1);
        assert_eq!(seeder.bytes_sent, len);

        let fetcher = swarm_f.behaviour().bitswap.stats();
        assert_eq!(fetcher.blocks_received, 1);
        assert_eq!(fetcher.bytes_received, len);
        assert!(!swarm_f.behaviour().bitswap.peers().is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn fetch_succeeds_when_one_peer_lacks_block() -> anyhow::Result<()> {
        let (peer_a, addr_a, mut swarm_a, _repo_a) = build_swarm().await;
        let (peer_b, addr_b, mut swarm_b, repo_b) = build_swarm().await;
        let (_, _, mut swarm_f, repo_f) = build_swarm().await;

        let block = create_block();
        let cid = *block.cid();
        repo_b.put_block(&block).await?;

        swarm_f.dial(DialOpts::peer_id(peer_a).addresses(vec![addr_a]).build())?;
        swarm_f.dial(DialOpts::peer_id(peer_b).addresses(vec![addr_b]).build())?;

        let mut connected = std::collections::HashSet::new();
        while connected.len() < 2 {
            tokio::select! {
                _ = swarm_a.next() => {}
                _ = swarm_b.next() => {}
                e = swarm_f.select_next_some() => {
                    if let SwarmEvent::ConnectionEstablished { peer_id, .. } = e {
                        connected.insert(peer_id);
                    }
                }
            }
        }

        swarm_f.behaviour_mut().bitswap.get(&cid, &[], None);

        loop {
            tokio::select! {
                _ = swarm_a.next() => {}
                _ = swarm_b.next() => {}
                _ = swarm_f.next() => {}
                Ok(true) = repo_f.contains(&cid) => break,
            }
        }

        assert_eq!(swarm_b.behaviour().bitswap.stats().blocks_sent, 1);

        Ok(())
    }

    #[tokio::test]
    async fn exchange_two_mib_block_succeeds_with_default_4mib_message_limit() -> anyhow::Result<()>
    {
        let (peer_a, addr_a, mut swarm_a, repo_a) = build_swarm().await;
        let (_, _, mut swarm_b, repo_b) = build_swarm().await;

        // A 2 MiB raw block plus its CID prefix & protobuf framing exceeds the old 2 MiB limit
        // and fits within the Bitswap 1.2.0 4 MiB default message limit.
        let data = vec![0xABu8; 2 * 1024 * 1024];
        let cid = Cid::new_v1(BlockCodec::Raw.into(), Code::Sha2_256.digest(&data));
        let block = Block::new(cid, data)?;
        repo_a.put_block(&block).await?;

        swarm_b.dial(DialOpts::peer_id(peer_a).addresses(vec![addr_a]).build())?;
        wait_on_connection(&mut swarm_b, &mut swarm_a, peer_a).await;

        swarm_b.behaviour_mut().bitswap.get(&cid, &[], None);

        loop {
            tokio::select! {
                _ = swarm_a.next() => {}
                _ = swarm_b.next() => {}
                Ok(true) = repo_b.contains(&cid) => break,
            }
        }

        let fetched = repo_b
            .get_block_now(&cid)
            .await?
            .expect("2 MiB block fetched");
        assert_eq!(fetched.data().len(), 2 * 1024 * 1024);

        Ok(())
    }

    #[test]
    fn multi_connection_failure_keeps_session_on_healthy_connection() {
        use super::{
            ConnectionEstablished, ConnectionId, Endpoint, FromSwarm, NotifyHandler, PortUse,
            handler,
        };

        let repo = Repo::new_memory();
        let mut behaviour = super::Behaviour::new(&repo, super::Config::default());
        let peer = PeerId::random();
        let conn1 = ConnectionId::new_unchecked(1);
        let conn2 = ConnectionId::new_unchecked(2);
        let addr: Multiaddr = "/memory/1".parse().unwrap();

        for conn_id in [conn1, conn2] {
            behaviour.on_swarm_event(FromSwarm::ConnectionEstablished(ConnectionEstablished {
                peer_id: peer,
                connection_id: conn_id,
                endpoint: &connexa::prelude::transport::ConnectedPoint::Dialer {
                    address: addr.clone(),
                    role_override: Endpoint::Dialer,
                    port_use: PortUse::Reuse,
                },
                failed_addresses: &[],
                other_established: 0,
            }));
            behaviour.on_connection_handler_event(peer, conn_id, handler::ToBehaviour::Ready);
        }

        assert!(behaviour.sessions.contains_key(&peer));
        assert_eq!(behaviour.ready_connections[&peer].len(), 2);

        // Failing conn1 must keep the session alive and route messages to conn2.
        behaviour.on_connection_handler_event(peer, conn1, handler::ToBehaviour::Failed);
        assert!(behaviour.sessions.contains_key(&peer));
        assert!(matches!(
            behaviour.select_handler(&peer),
            Some(NotifyHandler::One(id)) if id == conn2
        ));

        // Failing conn2 leaves no ready connections, tearing down the session.
        behaviour.on_connection_handler_event(peer, conn2, handler::ToBehaviour::Failed);
        assert!(!behaviour.sessions.contains_key(&peer));
        assert!(behaviour.select_handler(&peer).is_none());
    }

    #[cfg(feature = "stream")]
    #[tokio::test]
    async fn concurrent_inbound_substreams_do_not_overwrite() -> anyhow::Result<()> {
        use super::handler;
        use super::message::{BitswapMessage, BitswapRequest};
        use crate::builder::DefaultIpfsBuilder;
        use asynchronous_codec::Framed;
        use futures::SinkExt;

        let bs_node = DefaultIpfsBuilder::new()
            .with_bitswap()
            .enable_memory_transport()
            .start()
            .await?;
        let bs_peer = bs_node.keypair().public().to_peer_id();
        bs_node
            .add_listening_address("/memory/0".parse().unwrap())
            .await?;
        let bs_addr = bs_node.listening_addresses().await?.pop().unwrap();

        let raw_node = DefaultIpfsBuilder::new()
            .with_streams()
            .enable_memory_transport()
            .start()
            .await?;
        let raw_peer = raw_node.keypair().public().to_peer_id();

        raw_node
            .connect(DialOpts::peer_id(bs_peer).addresses(vec![bs_addr]).build())
            .await?;

        let cid1 = Cid::new_v1(BlockCodec::Raw.into(), Code::Sha2_256.digest(b"stream-1"));
        let cid2 = Cid::new_v1(BlockCodec::Raw.into(), Code::Sha2_256.digest(b"stream-2"));

        // Open two concurrent Bitswap substreams before sending on the first one.
        let s1 = raw_node.open_stream(bs_peer, "/ipfs/bitswap/1.2.0").await?;
        let s2 = raw_node.open_stream(bs_peer, "/ipfs/bitswap/1.2.0").await?;

        let mut f1 = Framed::new(
            s1,
            prost_codec::Codec::<super::bitswap_pb::Message>::new(handler::DEFAULT_MAX_BUF_SIZE),
        );
        let mut f2 = Framed::new(
            s2,
            prost_codec::Codec::<super::bitswap_pb::Message>::new(handler::DEFAULT_MAX_BUF_SIZE),
        );

        let m1 = BitswapMessage::new(false)
            .add_request(BitswapRequest::have(cid1))
            .into_proto()?;
        let m2 = BitswapMessage::new(false)
            .add_request(BitswapRequest::have(cid2))
            .into_proto()?;

        f1.send(m1).await?;
        f2.send(m2).await?;
        f1.close().await?;
        f2.close().await?;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let wants = bs_node.bitswap_wantlist(Some(raw_peer)).await?;
            if wants.contains(&cid1) && wants.contains(&cid2) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for both concurrent inbound substreams; got wants={wants:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        raw_node.exit_daemon().await;
        bs_node.exit_daemon().await;
        Ok(())
    }

    async fn build_swarm() -> (PeerId, Multiaddr, Swarm<Behaviour>, Repo<DefaultStorage>) {
        let repo = Repo::new_memory();

        let mut swarm = SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_other_transport(|kp| {
                MemoryTransport::default()
                    .upgrade(Version::V1)
                    .authenticate(noise::Config::new(kp).expect("valid config"))
                    .multiplex(yamux::Config::default())
                    .timeout(Duration::from_secs(20))
                    .boxed()
            })
            .expect("")
            .with_behaviour(|_| Behaviour {
                bitswap: super::Behaviour::new(&repo, super::Config::default()),
                address_book: crate::p2p::addressbook::Behaviour::with_config(
                    crate::p2p::addressbook::Config {
                        store_on_connection: true,
                        ..Default::default()
                    },
                ),
            })
            .expect("")
            .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(30)))
            .build();

        Swarm::listen_on(&mut swarm, "/memory/0".parse().unwrap()).unwrap();

        if let Some(SwarmEvent::NewListenAddr { address, .. }) = swarm.next().await {
            let peer_id = swarm.local_peer_id();
            return (*peer_id, address, swarm, repo);
        }

        unreachable!()
    }

    #[derive(NetworkBehaviour)]
    #[behaviour(prelude = "connexa::prelude::swarm::derive_prelude")]
    struct Behaviour {
        bitswap: super::Behaviour,
        address_book: crate::p2p::addressbook::Behaviour,
    }
}
