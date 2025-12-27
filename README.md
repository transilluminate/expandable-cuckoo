# Expandable Cuckoo & Orthogonal Consensus

A suite of high-performance, probabilistic data structures for distributed systems and gossip protocols.

This project consists of two core crates:

1.  **[expandable-cuckoo-filter](./expandable-cuckoo-filter)**: A thread-safe, auto-expanding Cuckoo filter that supports persistence and deterministic "edge-salted" hashing.
2.  **[orthogonal-cuckoo](./orthogonal-cuckoo)**: A consensus layer that leverages uncorrelated false positives across multiple peers to achieve near-zero error rates in distributed meshes.

## Why this exists?

Distributed systems often need to answer the question: *"Does any peer in the network have this item?"* or *"Is this item valid globally?"*

By using **Orthogonal Hashing** (each peer having a unique seed), we can combine multiple "noisy" probabilistic answers into a single, extremely high-confidence consensus. 

## Getting Started

From the root of this workspace, you can test everything at once:

```bash
cargo test
```

## Licensing

Licensed under the MIT License. See [LICENSE](./LICENSE) in each package for details.
