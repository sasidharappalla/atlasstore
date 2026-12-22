# AtlasStore architecture

This document covers how AtlasStore writes, reads, and repairs data, what it guarantees, and what it gives up in return.

## Data model

An object version is a **manifest**: the object's metadata plus an ordered list of chunks. Each chunk has a random ID, a SHA-256 checksum, and a list of the nodes that hold a copy.

Chunk IDs are random and never reused. Overwriting an object therefore writes new chunks beside the old ones, and no running read can see them change.

## Write path

1. The gateway asks the metadata service for the active nodes. With fewer than two, it refuses the write.
2. It reads the body 4 MB at a time and sends each chunk to three nodes in parallel.
3. A storage node writes the chunk to a temporary file, syncs it, renames it into place, and syncs the directory. Only then does it reply.
4. If fewer than two nodes stored a chunk, the upload fails with `503` and its chunks are deleted.
5. After the last chunk, the gateway commits the manifest in one transaction. This is the moment the new version exists.
6. The chunks of the replaced version are deleted in the background.

**If the commit times out,** the gateway can't know whether it was applied. It keeps the new chunks, because leaking a few is better than deleting data that may be live.

**If the client disconnects,** the body ends without a clean end-of-stream. The gateway treats that as a failure and never as a shorter file.

## Read path

The gateway reads the manifest in one snapshot, then streams chunks in order while fetching up to a few ahead. For each chunk it tries nodes that are believed to be up first, checks the checksum, and moves to the next copy on any error or mismatch.

If every copy of a chunk fails after the response has started, the gateway drops the connection. The client sees a short body instead of wrong data.

## Failure detection and repair

- Storage nodes send a heartbeat every 5 seconds. After 15 seconds of silence the worker marks a node **suspect**, and after 30 seconds **dead**. Only **active** nodes count as holding a live copy.
- Every 30 seconds the worker asks for chunks with fewer than three live copies. For each one it copies from a live node to a node without a copy, and then updates the chunk's node list.
- The receiving node checks the checksum before accepting a copy, so a damaged copy can't spread.
- A node that is down stays in the chunk's node list. If it comes back, its copies count again.
- At most one repair per chunk runs at a time. A failed repair is retried by the next scan with fresh metadata.

**Scrubbing.** Every hour (`SCRUB_INTERVAL`), the worker asks each node to re-read its copies and compare checksums. Damaged or missing copies are dropped from the node list, and the repair loop replaces them. If every copy is bad, the worker logs an error and changes nothing.

## Guarantees

| Event | Outcome |
|---|---|
| One node lost | No data loss. Reads and writes continue |
| Two nodes lost at once | An acknowledged write that reached only two nodes can be lost. Data with three copies survives |
| Power loss after a write is acknowledged | The data is on disk on at least two nodes |
| Upload fails or the client disconnects | The previous version is unchanged |
| Two uploads to the same key at once | One wins completely. Versions never mix |
| A copy is corrupted on disk | Reads use another copy, and the scrub replaces it |
| Metadata service down | Reads and writes fail until it returns. With PostgreSQL, no data is lost |

## Trade-offs

**Two of three copies before acknowledging.** Waiting for all three would make one slow or dead node block every write. Waiting for one would risk losing acknowledged data. The missing third copy is added by the repair loop.

**Sync on every chunk.** This costs upload throughput, but without it a power cut could lose data that a client was told is safe.

**Repair starts at 15 seconds.** A short network problem can cause some unneeded copying. Waiting longer would leave data exposed for longer.

**A central metadata service.** It makes atomic versions simple, at the price of a single point of failure.

**4 MB chunks.** Smaller chunks spread load better but need more metadata. Larger ones hold more memory per request.

## Security

- Every request needs a bearer token or a valid signed URL. A signature covers the method, bucket, object, and expiry time, so a download link can't be used to delete the object or read another.
- Requests are rate limited per IP address, and uploads, deletes, and signed URLs are recorded in an audit log.
- The development token and signing secret are defaults. Set `SIGNING_SECRET` before exposing the gateway.
