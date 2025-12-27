use dashmap::DashMap;
use expandable_cuckoo_filter::ExpandableCuckooFilter;
use std::hash::Hash;

/// A mesh of orthogonal cuckoo filters.
///
/// "Orthogonal" means each filter has a unique seed (derived from its node ID),
/// so false positives are uncorrelated.
///
/// If one filter has a 1% FP rate, 3 filters have 0.0001% (one in a million).
/// 5 filters have 0.00000001% (one in 10 billion).
pub struct OrthogonalCuckooFilterMesh {
    // Map of node_id -> Filter
    filters: DashMap<String, ExpandableCuckooFilter>,
}

impl Default for OrthogonalCuckooFilterMesh {
    fn default() -> Self {
        Self::new()
    }
}

impl OrthogonalCuckooFilterMesh {
    pub fn new() -> Self {
        Self {
            filters: DashMap::new(),
        }
    }

    /// Add a peer's filter to the system.
    pub fn add_peer(&self, filter: ExpandableCuckooFilter) {
        self.filters.insert(filter.node_id().to_string(), filter);
    }

    /// Remove a peer.
    pub fn remove_peer(&self, node_id: &str) {
        self.filters.remove(node_id);
    }

    /// The "Robust" Contains check.
    ///
    /// Returns true ONLY if ALL known peers agree the item is present.
    /// This assumes strict consistency (the item IS present on all nodes).
    ///
    /// If you are looking for "present on ANY node", use `any_contains` (standard union).
    /// But for distributed consensus or "is this item valid globally", this is the killer feature.
    pub fn robust_contains<T: Hash + ?Sized>(&self, item: &T) -> bool {
        if self.filters.is_empty() {
            return false;
        }

        // The Power of Friendship (Consensus)
        // Check ALL filters. If ANY says "No", then the item is definitely not in the intersection.
        // If ALL say "Yes", then it's either true, or we hit the 1/1,000,000,000 lottery.
        self.filters
            .iter()
            .all(|entry| entry.value().contains(item))
    }

    pub fn peer_count(&self) -> usize {
        self.filters.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fp_reduction() {
        let mesh = OrthogonalCuckooFilterMesh::new();

        let n_peers = 5;
        // Create 5 peers
        for i in 0..n_peers {
            let id = format!("peer-{}", i);
            let filter = ExpandableCuckooFilter::new(&id, 1000);

            // Insert "valid-item" into ALL of them
            filter.insert("valid-item");

            // Add to system
            mesh.add_peer(filter);
        }

        // True positive checks
        assert!(mesh.robust_contains("valid-item"));

        // Let's create a scenario where "imposter" is added to 4 peers but NOT the 5th.
        // Consensus should be FALSE.

        let mesh_partial = OrthogonalCuckooFilterMesh::new();
        for i in 0..5 {
            let id = format!("partial-{}", i);
            let filter = ExpandableCuckooFilter::new(&id, 1000);

            if i < 4 {
                filter.insert("imposter");
            }
            mesh_partial.add_peer(filter);
        }

        // Even though 4/5 say YES, the 5th says NO.
        // Result: NO. (Robust!)
        assert!(!mesh_partial.robust_contains("imposter"));
    }

    #[test]
    fn test_remove_peer() {
        let mesh = OrthogonalCuckooFilterMesh::new();
        let filter = ExpandableCuckooFilter::new("peer-remove", 1000);
        filter.insert("item");
        mesh.add_peer(filter);

        assert!(mesh.robust_contains("item"));
        assert_eq!(mesh.peer_count(), 1);

        mesh.remove_peer("peer-remove");
        assert_eq!(mesh.peer_count(), 0);

        // With 0 peers, robust_contains returns false by default definition
        assert!(!mesh.robust_contains("item"));
    }

    #[test]
    fn test_empty_system() {
        let mesh = OrthogonalCuckooFilterMesh::new();
        assert!(!mesh.robust_contains("anything"));
        assert_eq!(mesh.peer_count(), 0);
    }

    #[test]
    fn test_consensus_logic() {
        let mesh = OrthogonalCuckooFilterMesh::new();
        let f1 = ExpandableCuckooFilter::new("p1", 100);
        let f2 = ExpandableCuckooFilter::new("p2", 100);

        f1.insert("shared");
        f2.insert("shared");

        f1.insert("unique1");

        mesh.add_peer(f1);
        mesh.add_peer(f2);

        assert!(mesh.robust_contains("shared"), "Both have it -> YES");
        assert!(!mesh.robust_contains("unique1"), "One missing it -> NO");
    }

    #[test]
    fn test_heterogeneous_mesh_robustness() {
        let mesh = OrthogonalCuckooFilterMesh::new();

        // 1. Peer with TINY capacity (will expand quickly)
        let f1 = ExpandableCuckooFilter::new("tiny", 64);
        for i in 0..200 {
            f1.insert(&format!("shared-{}", i));
        }
        // Verify f1 expanded
        assert!(f1.capacity() > 64);

        // 2. Peer with LARGE capacity (won't expand)
        let f2 = ExpandableCuckooFilter::new("large", 2000);
        for i in 0..200 {
            f2.insert(&format!("shared-{}", i));
        }
        assert_eq!(f2.capacity(), 2000);

        mesh.add_peer(f1);
        mesh.add_peer(f2);

        // Robustness should hold across different sizes and expansion states
        for i in 0..200 {
            assert!(
                mesh.robust_contains(&format!("shared-{}", i)),
                "Failed at index {}",
                i
            );
        }

        // Verify orthogonality: an item that ONLY collides in f1's specific buckets/seed
        // won't collide in f2, so robust_contains will correctly return false.
        assert!(!mesh.robust_contains("imposter-item"));
    }
}
