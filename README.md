# Fly.io Distributed Systems Challenges

Solutions to the [Fly.io Gossip Glomers](https://fly.io/dist-sys/) distributed systems challenges, implemented in Go using the [Maelstrom](https://github.com/jepsen-io/maelstrom) testing framework.

---

## Challenges

### 1. Echo
A single node receives echo messages and replies with the same message body, returning `echo_ok`. Serves as an introduction to the Maelstrom node model, message handlers, and the request/response cycle over STDIN/STDOUT.

**Key concepts:** Maelstrom node lifecycle, JSON message handling, handler registration.

---

### 2. Unique ID Generation
Each node must generate globally unique IDs that never collide across nodes or time, even under network partitions where nodes cannot communicate.

**Key concepts:** Decentralised ID generation, combining node ID (unique in space) with a per-node counter (unique in time) to guarantee global uniqueness without coordination.

---

### 3. Broadcast
Nodes must propagate broadcast messages to all other nodes in the cluster, handle `read` requests returning all seen messages, and remain correct under network partitions. Optimised to meet latency and message efficiency targets with 25 nodes and 100ms simulated network delay.

**Key concepts:**
- **Flooding with deduplication** — each node forwards new messages to neighbors and drops already-seen ones
- **Custom tree topology** — branching factor 5 tree replacing the default grid, reducing max hops from 8 to 2 and keeping msgs/op under 30
- **Fault tolerance via retries** — a background goroutine retries unacknowledged messages after partitions heal
- **Inflight tracking** — prevents RPC flooding by skipping retries for messages with an in-flight acknowledgement pending
- **Mutex-protected shared state** — concurrent goroutines safely access shared message store and pending/inflight maps

**Results (25 nodes, 100ms latency, rate 100):**
- msgs/op: ~28.7 (target: < 30)
- Median latency: 0ms (target: < 400ms)
- Max latency: 0ms (target: < 600ms)

---

## Running the Challenges

**Prerequisites:** Go, Java, [Maelstrom binary](https://github.com/jepsen-io/maelstrom/releases)

**Build:**
```bash
cd maelstrom-echo && go build -o maelstrom-echo .
cd maelstrom-unique-ids && go build -o maelstrom-unique-ids .
cd maelstrom-broadcast && go build -o maelstrom-broadcast .
```

**Test:**
```bash
# Echo
./maelstrom test -w echo --bin ./maelstrom-echo/maelstrom-echo --node-count 1 --time-limit 10

# Unique IDs
./maelstrom test -w unique-ids --bin ./maelstrom-unique-ids/maelstrom-unique-ids --node-count 3 --time-limit 30 --rate 1000 --availability total --nemesis partition

# Broadcast
./maelstrom test -w broadcast --bin ./maelstrom-broadcast/maelstrom-broadcast --node-count 25 --time-limit 20 --rate 100 --latency 100 --nemesis partition
```
