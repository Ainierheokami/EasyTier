//! Leaves a direct connection that is much slower than the relay path (flag `relay_slow_direct`).
//!
//! Each node picks the route for what it sends itself: by the fewest hops by default, by latency
//! with `latency_first`. A direct connection is one hop, so a node without `latency_first` keeps
//! sending over it however slow it is: a punch that went out through a proxy or a VPN abroad, a bad
//! carrier route. `latency_first` here only moves what this node sends. With `relay_slow_direct` we
//! close such a connection and refuse new direct connections with that peer for a while, so both
//! sides go through the relay, whatever the peer runs or is configured with.
//!
//! Only punched and accepted connections are left: one we dial (a configured server, a peer's
//! listener) would be dialed again at once.
//!
//! When the node goes offline (no peer left), the cooldowns are forgotten: the next network may
//! punch through properly.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use dashmap::DashMap;
use tokio::time::Instant;

use crate::{
    common::{PeerId, global_ctx::ArcGlobalCtx},
    peers::{peer_map::PeerMap, route_trait::Route},
};

const CHECK_INTERVAL: Duration = Duration::from_secs(2);
/// How long the direct path must stay slow: a busy direct link measures slower than an idle relay
/// for a moment while a stream starts.
const SLOW_FOR: Duration = Duration::from_secs(10);
/// Slow means both: at least this many times the relay's latency...
const MIN_RATIO: i32 = 2;
/// ...and at least this much more.
const MIN_EXTRA_MS: i32 = 50;
const FIRST_COOLDOWN: Duration = Duration::from_secs(5 * 60);
const MAX_COOLDOWN: Duration = Duration::from_secs(30 * 60);

/// Peers we keep off direct connections for now.
#[derive(Debug, Default)]
pub struct DirectGate {
    /// Peer to the end of its cooldown and the cooldown's length (doubled on the next one).
    cooldowns: DashMap<PeerId, (Instant, Duration)>,
}

impl DirectGate {
    /// Whether a direct connection with `peer_id` is refused now.
    pub fn refuses(&self, peer_id: PeerId) -> bool {
        self.cooldowns
            .get(&peer_id)
            .is_some_and(|entry| entry.0 > Instant::now())
    }

    fn cool_down(&self, peer_id: PeerId) -> Duration {
        let length = self
            .cooldowns
            .get(&peer_id)
            .map(|entry| (entry.1 * 2).min(MAX_COOLDOWN))
            .unwrap_or(FIRST_COOLDOWN);
        self.cooldowns
            .insert(peer_id, (Instant::now() + length, length));
        length
    }

    fn clear(&self) {
        self.cooldowns.clear();
    }
}

/// Whether a direct path of `direct_ms` is slow next to a relay path of `relay_ms`.
fn much_slower(direct_ms: i32, relay_ms: i32) -> bool {
    direct_ms >= relay_ms.saturating_mul(MIN_RATIO) && direct_ms - relay_ms >= MIN_EXTRA_MS
}

pub(crate) async fn run(
    gate: Arc<DirectGate>,
    global_ctx: ArcGlobalCtx,
    peers: Arc<PeerMap>,
    route: Box<dyn Route + Send + Sync>,
) {
    let mut slow_since: HashMap<PeerId, Instant> = HashMap::new();
    loop {
        tokio::time::sleep(CHECK_INTERVAL).await;

        if peers.list_peers_with_conn().await.is_empty() {
            gate.clear();
            slow_since.clear();
            continue;
        }
        if !global_ctx.get_flags().relay_slow_direct {
            slow_since.clear();
            continue;
        }

        let routes = route.list_routes().await;
        // A node others are reached through (our server, a relay) is never left.
        let relays: HashSet<PeerId> = routes
            .iter()
            .flat_map(|r| {
                [Some(r.next_hop_peer_id), r.next_hop_peer_id_latency_first]
                    .into_iter()
                    .flatten()
                    .filter(move |hop| *hop != r.peer_id)
            })
            .collect();

        let now = Instant::now();
        let mut slow_now = HashSet::new();
        for r in &routes {
            let peer_id = r.peer_id;
            if r.next_hop_peer_id != peer_id || relays.contains(&peer_id) {
                continue;
            }
            // A connection we dial (a configured server, a listener) would be dialed again at once:
            // only punched and accepted connections are left.
            if peers
                .get_peer_by_id(peer_id)
                .is_none_or(|peer| peer.has_dialed_conn())
            {
                continue;
            }
            let (Some(relay_hop), Some(relay_ms)) =
                (r.next_hop_peer_id_latency_first, r.path_latency_latency_first)
            else {
                continue;
            };
            if relay_hop == peer_id || !much_slower(r.path_latency, relay_ms) {
                continue;
            }
            slow_now.insert(peer_id);
            let since = *slow_since.entry(peer_id).or_insert(now);
            if now.duration_since(since) < SLOW_FOR {
                continue;
            }
            slow_since.remove(&peer_id);
            let cooldown = gate.cool_down(peer_id);
            tracing::warn!(
                peer_id,
                hostname = %r.hostname,
                direct_ms = r.path_latency,
                relay_ms,
                ?cooldown,
                "direct connection much slower than the relay, leaving it"
            );
            if let Err(e) = peers.close_peer(peer_id).await {
                tracing::warn!(peer_id, ?e, "could not close the slow direct connection");
            }
        }
        slow_since.retain(|peer_id, _| slow_now.contains(peer_id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_needs_both_ratio_and_margin() {
        assert!(much_slower(386, 39));
        assert!(!much_slower(70, 30)); // twice as slow, but only 40 ms more
        assert!(!much_slower(150, 100)); // 50 ms more, but not twice
        assert!(much_slower(200, 100));
    }

    #[tokio::test]
    async fn cooldown_doubles_up_to_the_limit() {
        let gate = DirectGate::default();
        assert!(!gate.refuses(1));
        assert_eq!(gate.cool_down(1), FIRST_COOLDOWN);
        assert!(gate.refuses(1));
        assert_eq!(gate.cool_down(1), FIRST_COOLDOWN * 2);
        assert_eq!(gate.cool_down(1), FIRST_COOLDOWN * 4);
        assert_eq!(gate.cool_down(1), MAX_COOLDOWN);
        gate.clear();
        assert!(!gate.refuses(1));
        assert_eq!(gate.cool_down(1), FIRST_COOLDOWN);
    }
}
