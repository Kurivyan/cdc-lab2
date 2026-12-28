# Notes

Team: Arman Azamatov

**How to run my image:** the tag is the full SHA of the commit on `main`. This starts all three nodes on ports 8001-8003:

```bash
IMAGE=ghcr.io/kurivyan/cdc-lab2:<full commit SHA> docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8003/log
```

**One design decision and why:** every node has one outgoing queue and one sender thread per peer. Messages are numbered,
and a batch leaves the queue only after the peer has confirmed it. If an answer is lost, the batch is sent again and
the receiver skips the numbers it already has. This gives exactly-once delivery in FIFO order, and a cut link never
slows down clients or the other link. Chat, store, money and snapshot markers all use these links; Chandy-Lamport
needs FIFO, because a marker must separate the money sent before it from the money sent after it.
The price: a node that restarts loses its memory and the numbering, so restarts are not supported (the lab keeps
all data in memory).

**One bug I had, how I found it, and a link to the commit that fixed it:**
