# Logical clocks

Team: Ns2ta (solo)

## Run the image

From the root of the fork, check out the commit you want to test. In Bash, run:

```bash
export IMAGE="ghcr.io/ns2ta/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker compose up -d
curl http://localhost:8001/health
docker compose down
```

## Why one queue per peer?

If A cannot reach C, A must still be able to answer a client and send a message to B.
Each outgoing channel has its own worker. It retries the same sequence number
until the receiver acknowledges it. The receiver remembers the last number
so a lost acknowledgement cannot cause a second deposit or a second clock tick.
The same queue carries transfers and snapshot markers. A marker can never
overtake money sent before the snapshot.

## A reply arrived too early

In a local run of `test_causal_order`, C's log contained only `answer` while
the A–C link was down. B had received the question from A, but C had not.
FIFO ordering on B–C could not tell C what was missing on A–C.
The [fix](https://github.com/Ns2ta/cdc-lab2/commit/3b5b504414bc6d3f839361426562c323ea42b945)
sends the number of visible messages per author before each send.
C now waits until its log covers those counts. Only then does it advance
both clocks and display the reply. The same test passed after this change.
