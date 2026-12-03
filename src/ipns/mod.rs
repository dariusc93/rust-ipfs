//! IPNS functionality around [`Ipfs`].

use futures_timeout::TimeoutFutureExt;
use std::borrow::Borrow;
use std::time::Duration;

use crate::path::{IpfsPath, PathRoot};
use crate::repo::DataStore;
use crate::{Ipfs, PeerId, RecordKey};

#[cfg(feature = "dns")]
mod dnslink;

#[cfg(feature = "dns")]
use connexa::prelude::transport::dns::DnsResolver;

/// IPNS facade around [`Ipns`].
#[derive(Clone, Debug)]
pub struct Ipns {
    ipfs: Ipfs,
    #[cfg(feature = "dns")]
    resolver: DnsResolver,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum IpnsOption {
    Local,
    #[default]
    DHT,
}

fn ipns_dht_key(peer: &PeerId) -> RecordKey {
    let mut key = b"/ipns/".to_vec();
    key.extend_from_slice(&peer.to_bytes());
    RecordKey::from(key)
}

impl Ipns {
    pub fn new(ipfs: Ipfs) -> Self {
        Ipns {
            ipfs,
            #[cfg(feature = "dns")]
            resolver: DnsResolver::default(),
        }
    }

    /// Set dns resolver
    #[cfg(feature = "dns")]
    pub fn set_resolver(&mut self, resolver: DnsResolver) {
        self.resolver = resolver;
    }

    /// Resolves a ipns path to an ipld path.
    // TODO: Implement ipns pubsub
    // TODO: Maybe implement a check to the dht store itself too?
    pub async fn resolve(&self, path: impl Borrow<IpfsPath>) -> Result<IpfsPath, IpnsError> {
        self.resolve_with_timeout(path, Duration::from_secs(60 * 2))
            .await
    }

    pub async fn resolve_with_timeout(
        &self,
        path: impl Borrow<IpfsPath>,
        timeout: Duration,
    ) -> Result<IpfsPath, IpnsError> {
        let path = path.borrow();
        match path.root() {
            PathRoot::Ipld(_) => Ok(path.clone()),
            PathRoot::Ipns(peer) => {
                use std::str::FromStr;

                use ipld_core::cid::Cid;
                use multihash::Multihash;

                let hash = Multihash::from_bytes(&peer.to_bytes()).map_err(anyhow::Error::from)?;

                let cid = Cid::new_v1(0x72, hash);

                let mb = format!(
                    "/ipns/{}",
                    cid.to_string_of_base(multibase::Base::Base36Lower)
                        .map_err(anyhow::Error::from)?
                );

                let repo = self.ipfs.repo();
                let datastore = repo.data_store();

                if let Ok(Some(data)) = datastore.get(mb.as_bytes()).await
                    && let Ok(resolved) = rust_ipns::Record::decode(data)
                        .map_err(std::io::Error::from)
                        .and_then(|record| {
                            //Although stored locally, we should verify the record anyway
                            record.verify(*peer)?;
                            let data = record.data()?;
                            let value = String::from_utf8_lossy(data.value());
                            IpfsPath::from_str(&value)
                                .and_then(|mut internal_path| {
                                    internal_path.path.push_split(path.iter()).map_err(|_| {
                                        crate::path::IpfsPathError::InvalidPath(value.to_string())
                                    })?;
                                    Ok(internal_path)
                                })
                                .map_err(|e| {
                                    std::io::Error::new(std::io::ErrorKind::InvalidData, e)
                                })
                        })
                {
                    return Ok(resolved);
                }

                let key = ipns_dht_key(peer);
                let stream = self
                    .ipfs
                    .dht_get_record(key.clone())
                    .timeout(timeout)
                    .await
                    .map_err(|_| anyhow::anyhow!("IPNS resolution timed out"))??;

                let record = collect_best_record(stream, &key, *peer, timeout).await?;

                let data = record.data()?;

                let value = String::from_utf8_lossy(data.value()).to_string();

                IpfsPath::from_str(&value)
                    .map_err(IpnsError::from)
                    .and_then(|mut internal_path| {
                        internal_path
                            .path
                            .push_split(path.iter())
                            .map_err(|_| crate::path::IpfsPathError::InvalidPath(value))?;
                        Ok(internal_path)
                    })
            }
            #[cfg(feature = "dns")]
            PathRoot::Dns(domain) => {
                let path_iter = path.iter();
                dnslink::resolve(self.resolver, domain, path_iter)
                    .timeout(timeout)
                    .await
                    .map_err(|_| anyhow::anyhow!("DNSLink resolution timed out"))?
                    .map_err(IpnsError::from)
            }
        }
    }

    pub async fn publish(
        &self,
        key: Option<&str>,
        path: impl Borrow<IpfsPath>,
        option: IpnsOption,
    ) -> Result<IpfsPath, IpnsError> {
        self.publish_with_timeout(key, path, option, None).await
    }

    pub async fn publish_with_timeout(
        &self,
        key: Option<&str>,
        path: impl Borrow<IpfsPath>,
        option: IpnsOption,
        timeout: Option<Duration>,
    ) -> Result<IpfsPath, IpnsError> {
        use connexa::prelude::dht::Quorum;
        use ipld_core::cid::Cid;
        use multihash::Multihash;
        use std::str::FromStr;

        let path = path.borrow();

        let keypair = match key {
            Some(key) => self
                .ipfs
                .keychain()
                .get(key)
                .await
                .map_err(anyhow::Error::from)?,
            None => self.ipfs.keypair().clone(),
        };

        let peer_id = keypair.public().to_peer_id();

        let hash = Multihash::from_bytes(&peer_id.to_bytes()).map_err(anyhow::Error::from)?;

        let cid = Cid::new_v1(0x72, hash);

        let mb = format!(
            "/ipns/{}",
            cid.to_string_of_base(multibase::Base::Base36Lower)
                .map_err(anyhow::Error::from)?
        );

        let repo = self.ipfs.repo();
        let _publish_guard = repo.ipns_publish_guard(&peer_id).await;
        let datastore = repo.data_store();

        let record_data = datastore.get(mb.as_bytes()).await?;
        let path_bytes = path.to_string();
        let mut seq = 0;
        let mut validity = chrono::Utc::now() + chrono::Duration::hours(48);

        if let Some(record) = record_data.as_ref() {
            let record = rust_ipns::Record::decode(record)?;
            // Verify the previous record even when it has expired.
            record.verify_signature(peer_id)?;
            validity = validity.max(record.validity()?.with_timezone(&chrono::Utc));
            seq = record.sequence();

            if record.value() != path_bytes.as_bytes() {
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("IPNS sequence exhausted"))?;
            }
        }

        let record = rust_ipns::Record::new(
            &keypair,
            path_bytes.as_bytes(),
            validity,
            seq,
            // IPNS TTL is a caching hint of 60 seconds.
            std::time::Duration::from_secs(60),
        )?;

        let bytes = record.encode()?;

        datastore.put(mb.as_bytes(), &bytes).await?;

        match option {
            IpnsOption::DHT => {
                let put = self
                    .ipfs
                    .dht_put_record(ipns_dht_key(&peer_id), bytes, Quorum::One);
                match timeout {
                    Some(duration) => put
                        .timeout(duration)
                        .await
                        .map_err(|_| anyhow::anyhow!("IPNS publish timed out"))??,
                    None => put.await?,
                }
            }
            IpnsOption::Local => {}
        };

        IpfsPath::from_str(&mb).map_err(IpnsError::from)
    }
}

#[non_exhaustive]
#[derive(thiserror::Error, Debug)]
pub enum IpnsError {
    #[error(transparent)]
    IpfsPath(#[from] crate::path::IpfsPathError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Ipns(#[from] rust_ipns::Error),
    #[error(transparent)]
    Any(#[from] anyhow::Error),
}

async fn collect_best_record<S>(
    mut stream: S,
    key: &RecordKey,
    peer: PeerId,
    timeout: Duration,
) -> Result<rust_ipns::Record, IpnsError>
where
    S: futures::Stream<Item = crate::Record> + Unpin,
{
    use futures::StreamExt;

    let mut best: Option<rust_ipns::Record> = None;
    let mut deadline = futures_timer::Delay::new(timeout);
    let mut timed_out = false;

    loop {
        tokio::select! {
            item = stream.next() => {
                let Some(record) = item else { break };
                if &record.key != key {
                    continue;
                }
                let Ok(decoded) = rust_ipns::Record::decode(&record.value) else {
                    continue;
                };
                if decoded.verify(peer).is_err() {
                    continue;
                }
                let replace = match &best {
                    None => true,
                    Some(current) => matches!(
                        decoded.compare(current),
                        Ok(std::cmp::Ordering::Greater)
                    ),
                };
                if replace {
                    best = Some(decoded);
                }
            }
            _ = &mut deadline => {
                timed_out = true;
                break;
            }
        }
    }

    best.ok_or_else(|| {
        if timed_out {
            anyhow::anyhow!("IPNS resolution timed out").into()
        } else {
            anyhow::anyhow!("No records found").into()
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::DefaultIpfsBuilder;
    use crate::{Keypair, Record};
    use futures::{StreamExt, stream};
    use std::str::FromStr;

    fn make_dht_record(keypair: &Keypair, value: &str, seq: u64) -> Record {
        let peer_id = keypair.public().to_peer_id();
        let validity = chrono::Utc::now() + chrono::Duration::hours(24);
        let rec =
            rust_ipns::Record::new(keypair, value.as_bytes(), validity, seq, Duration::from_secs(60))
                .unwrap();
        Record {
            key: ipns_dht_key(&peer_id),
            value: rec.encode().unwrap(),
            publisher: Some(peer_id),
            expires: None,
        }
    }

    #[tokio::test]
    async fn collect_best_record_keeps_received_records_on_timeout() {
        let keypair = Keypair::generate_ed25519();
        let peer = keypair.public().to_peer_id();
        let key = ipns_dht_key(&peer);

        let rec1 = make_dht_record(&keypair, "/ipfs/QmFirst", 1);
        let rec2 = make_dht_record(&keypair, "/ipfs/QmSecond", 2);
        let bad = Record {
            key: key.clone(),
            value: b"not-a-valid-record".to_vec(),
            publisher: None,
            expires: None,
        };

        // Stream yields records and then stalls forever (never terminates).
        let stalled_stream = stream::iter([rec1, bad, rec2]).chain(stream::pending());

        let best = collect_best_record(stalled_stream, &key, peer, Duration::from_millis(50))
            .await
            .expect("already-received valid record must be kept on timeout");
        assert_eq!(best.sequence(), 2);
        assert_eq!(best.value(), b"/ipfs/QmSecond");
    }

    #[tokio::test]
    async fn collect_best_record_distinguishes_timeout_and_empty_stream() {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let key = ipns_dht_key(&peer);

        let err_empty = collect_best_record(stream::empty(), &key, peer, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(err_empty.to_string().contains("No records found"));

        let err_timeout =
            collect_best_record(stream::pending(), &key, peer, Duration::from_millis(30))
                .await
                .unwrap_err();
        assert!(err_timeout.to_string().contains("timed out"));
    }

    async fn put_local_record(ipfs: &Ipfs, keypair: &Keypair, target: &IpfsPath, seq: u64) -> IpfsPath {
        use ipld_core::cid::Cid;
        use multihash::Multihash;

        let peer_id = keypair.public().to_peer_id();
        let hash = Multihash::from_bytes(&peer_id.to_bytes()).unwrap();
        let cid = Cid::new_v1(0x72, hash);
        let mb = format!(
            "/ipns/{}",
            cid.to_string_of_base(multibase::Base::Base36Lower).unwrap()
        );
        let validity = chrono::Utc::now() + chrono::Duration::hours(24);
        let rec = rust_ipns::Record::new(
            keypair,
            target.to_string().as_bytes(),
            validity,
            seq,
            Duration::from_secs(60),
        )
        .unwrap();
        ipfs.repo()
            .data_store()
            .put(mb.as_bytes(), &rec.encode().unwrap())
            .await
            .unwrap();
        IpfsPath::from_str(&mb).unwrap()
    }

    #[tokio::test]
    async fn resolve_ipns_recursive_handles_chains_cycles_and_depth_limit() {
        let ipfs = DefaultIpfsBuilder::new()
            .enable_memory_transport()
            .start()
            .await
            .unwrap();

        let target = IpfsPath::from_str("/ipfs/QmdfTbBqBPQ7VNxZEYEj14VmRuZBkqFbiwReogJgS1zR1n")
            .unwrap();
        let key_b = Keypair::generate_ed25519();
        let key_c = Keypair::generate_ed25519();

        // Chain: default -> key_b -> target
        let path_b = put_local_record(&ipfs, &key_b, &target, 0).await;
        let path_a = ipfs
            .ipns()
            .publish(None, &path_b, IpnsOption::Local)
            .await
            .unwrap();

        // Non-recursive stops after one hop.
        assert_eq!(ipfs.resolve_ipns(&path_a, false).await.unwrap(), path_b);
        // Recursive follows the full chain to /ipfs/...
        assert_eq!(ipfs.resolve_ipns(&path_a, true).await.unwrap(), target);

        // Two-node cycle: default -> key_b -> default must error, not return an unresolved path.
        let _ = put_local_record(&ipfs, &key_b, &path_a, 1).await;
        let err = ipfs.resolve_ipns(&path_a, true).await.unwrap_err();
        assert!(
            err.to_string().contains("cycle"),
            "expected cycle error, got: {err:#}"
        );

        // Expanding self-reference: key_c -> /ipns/<key_c>/sub hits max recursion depth.
        let path_c_base = IpfsPath::from(key_c.public().to_peer_id());
        let path_c_sub = path_c_base.sub_path("sub").unwrap();
        let _ = put_local_record(&ipfs, &key_c, &path_c_sub, 0).await;
        let err = ipfs.resolve_ipns(&path_c_base, true).await.unwrap_err();
        assert!(
            err.to_string().contains("maximum depth"),
            "expected max depth error, got: {err:#}"
        );

        ipfs.exit_daemon().await;
    }
}
