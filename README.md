Mini-Kafka: Distributed Append-Only Log in Rust

Overview

Mini-Kafka is a high-throughput, distributed commit log and message broker built from scratch in Rust. Inspired by Apache Kafka, it is designed to demonstrate core systems engineering primitives—zero-copy binary networking, lock-free actor concurrency, batched Write-Ahead Log (WAL) durability, and quorum-based leader-follower replication—without relying on heavy external frameworks.

Core Architecture & Features

1. Custom Binary Wire Protocol & Zero-Copy Networking

• Length-Prefixed TCP Framing: Implements a custom binary protocol ([4-byte Big-Endian Length][1-byte Tag][Payload]) using tokio_util::codec::{Decoder, Encoder} with a strict maximum frame size guard to prevent Out-Of-Memory (OOM) attacks.
• Zero-Copy Buffer Management: Uses bytes::BytesMut and bytes::Bytes (split_to().freeze()) to slice incoming network payloads and pass ownership across threads and storage tasks via reference counting without duplicating memory.
• Buffered Network Writes: Batches outbound responses using tokio::io::BufWriter and disables Nagle's algorithm (TCP_NODELAY) for predictable low-latency delivery.

2. Lock-Free Sharded Actor Concurrency & Backpressure

• Single-Owner Partition Actors: Each (topic, partition) runs as an isolated Tokio task with exclusive ownership of its disk files, completely eliminating cross-thread Mutex contention on the hot write path.
• Bounded Channel Backpressure: Client connections communicate with partition actors over bounded tokio::sync::mpsc channels. If disk I/O saturates, channels fill up and naturally apply TCP backpressure to producers rather than exhausting server memory.

3. Durable Segmented Storage & Group Commit

• Append-Only Log & Offset Index: Persists records to sequential .log files alongside a fixed-width 16-byte .idx offset-to-byte-position index for fast O(1) random-access lookups and crash recovery.
• Opportunistic Group Commit: Partition actors drain queued producer writes into batches (up to 64 records) and flush them in a single write_all + sync_data (fsync) cycle, amortizing disk durability overhead across concurrent producers.

4. Quorum-Based Leader-Follower Replication

• High-Watermark (HWM) Tracking: Followers open persistent TCP streams to the leader to pull new log entries sequentially.
• Event-Driven Long Polling: Uses tokio::sync::watch channels so followers sleep with zero CPU overhead when caught up and wake immediately upon new leader appends.
• Configurable Write Quorum: The leader tracks each follower's replicated offset and only acknowledges ProduceReq writes to clients once a configurable quorum of nodes has persisted the record.

5. Built-In Benchmarking & Tail Latency Observability

• Multi-Worker Load Generator: Includes an integrated benchmark mode that spawns concurrent producers across multiple partitions.
• Tail Latency Profiling: Uses hdrhistogram to measure end-to-end write throughput (msgs/sec) alongside exact p50, p95, p99, and p99.9 latency percentiles under load.

Tech Stack

• Language: Rust (2021 Edition)
• Async Runtime & I/O: tokio, tokio-util
• Memory & Zero-Copy Buffers: bytes
• Telemetry & Benchmarking: hdrhistogram

Wire Protocol Specification

Tag Message Type Payload Layout Description
1
ProduceReq [u16 topic_len][topic][u32 partition][u32 len][payload] Appends a record to a topic partition.
2
ProduceRes [u64 offset] Confirms the record is committed at offset.
3
FetchReq [u16 topic_len][topic][u32 partition][u64 offset][u32 max_bytes] Reads records starting from offset.
4
FetchRes [u32 count] + repeated([u64 offset][u32 len][payload]) Returns a batch of log records.
5
ReplicateReq [u16 topic_len][topic][u32 partition][u64 next_offset] Follower heartbeat & replication pull request.
6
ErrorRes [u16 msg_len][utf8_message] Reports protocol or storage errors.

Project Modes & Usage

The binary supports three execution modes out of the box:

1. Leader Node (Standalone or Quorum Mode):bash
   cargo run --release -- leader 127.0.0.1:9001 ./data-leader 2
   Use code with caution.
2. Follower Node (Replicates partitions from the leader):bash
   cargo run --release -- follower 127.0.0.1:9002 ./data-follower 127.0.0.1:9001
   Use code with caution.
3. Benchmark Harness (Measures throughput & tail latency):bash
   cargo run --release -- bench 127.0.0.1:9001
   Use code with caution.

### How to Test All 5 Layers Locally

1. **Run a 2-Node Replicated Cluster (Quorum = 2):**
   - Terminal 1 (Leader): `cargo run --release -- leader 127.0.0.1:9001 ./data-leader 2`
   - Terminal 2 (Follower): `cargo run --release -- follower 127.0.0.1:9002 ./data-follower 127.0.0.1:9001`
   - Terminal 3 (Benchmark): `cargo run --release -- bench 127.0.0.1:9001`

### Key Details to Compare Against Your Own Implementation

- **Zero-Copy Slicing (`src.split_to(frame_len).freeze()`):** Notice how `LogCodec::decode` extracts payloads as `Bytes` without calling `.to_vec()`. Those exact underlying heap bytes travel through the `mpsc` channel all the way to `PartitionLog::append_batch` without copying.
- **Lock-Free Partition Actors:** Instead of wrapping `HashMap<Topic, PartitionLog>` in a `Mutex` (which would block async worker threads during `fsync`), each partition owns its `File` handles exclusively inside a single Tokio task.
- **Opportunistic Group Commit:** The `while batch_payloads.len() < 64 { match rx.try_recv() ... }` loop drains queued producer writes before calling `sync_data()`, turning 64 expensive disk flushes into 1.
- **Watch-Channel Long Polling:** Followers use `tokio::sync::watch` (`hwm_rx.changed()`) to sleep with zero CPU usage until the leader appends new records, avoiding tight polling loops.
