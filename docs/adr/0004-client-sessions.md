# 0004 · Reuse request identities after response loss

**Accepted.** A committed registration supplies an ID from its log index. A client assigns a sequence to each logical write before its first attempt. The application saves the reply beside the mutation and the applied index. Retries of the same identity return that reply while the session remains valid.

Concurrent requests can finish out of order. The acknowledgement watermark advances only over a contiguous prefix of consumed responses. The server can then discard those responses and reject any later replay from that prefix. The client must never reuse an identity for a different command.

The leader supplies a timestamp with each proposal. Replicas use identical log input for idle expiry. Expiration and previously acknowledged identities surface an unknown outcome. Reconcile against application state before opening a new session. The mechanism covers retries within a retained session. It provides no unconditional guarantee for abandoned sessions or effects in another service.
