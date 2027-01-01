# Lab 2 — Logical Clocks

**Team** — bekaaas (solo)

## Running the image

From the root of the fork on the commit published by GitHub Actions, run these commands in Bash.

```bash
export IMAGE="ghcr.io/bekaaas/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker compose up -d
curl http://127.0.0.1:8001/health
```

The three nodes listen on host ports 8001, 8002 and 8003. Run `docker compose down` to stop them. The nodes keep all state in memory.

## Why each peer has its own queue

If A loses its connection to C, it can still send messages to B. Each worker retries the first packet in its queue until it gets an acknowledgement. The packet keeps its ID across retries, so a lost acknowledgement cannot cause a second credit or a second clock tick. Transfers and snapshot markers share the same queue. This prevents a marker from overtaking an earlier transfer on that channel.

## A bug found during testing

After Part 2, `test_causal_order` failed. With the A–C link down, C showed B's answer while A's question was still missing. The vector clock included receive events, so its counters could not tell C how many chat messages it needed. The [fix in Part 3](https://github.com/bekaaas/cdc-lab2/commit/ae5b4d2d3136ed31e57e317f3ca89ff2d562e0dd) sends a separate count of messages already displayed from each sender. C buffers the answer until those counts are satisfied. Only then does it advance its clocks and display the answer.
