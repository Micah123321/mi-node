# Traffic report reliability

## Child authentication identities

64-bit nodes advertise `X-Mi-Node-Child-Rate: 1` on panel HTTP requests,
including bandwidth requests and WebSocket handshakes. 32-bit nodes do not
advertise this capability. Existing accounts retain their original ID and UUID.
The panel may additionally send `{id: 1099511627776 + DB_identity_id, uuid,
speed_limit, device_limit, billing_user_id, billing_node_id}`; IDs must remain
below 2^53 and require a 64-bit runtime. This is an allocated ID range, not a
bit encoding of an account or node.

Traffic keys and access entry user IDs remain authentication IDs, including
bytes written after user deletion or UUID rotation. The panel resolves the
identity to its billing account and child node. No child traffic payload,
report field, multiplier, or spool format is added.

`billing_user_id` (falling back to the authentication ID) groups token buckets,
device admission, alive IPs, online counts, device reports and user metrics.
IP sets are merged per account. If alias limits disagree, the strictest positive
speed/device limit wins; zero means unlimited only when no alias sets a limit.
Device sync from the panel uses real account IDs. `billing_node_id` is preserved
as metadata and participates in user change detection.

A remove delta naming a real account expands to its authentication aliases;
a delta naming a child authentication ID removes only that identity. Both
kernels close tracked TCP and UDP streams when an identity is removed or its
credential changes, while preserving the counters for already-transferred
bytes. Closing a known parent UUID also covers its account aliases. Xray
device admission retains its existing TCP-only IP tracking.

## Quota revocation and reconciliation

The panel remains the authority for account eligibility and billing rates.
Node accounting reports and panel quota checks are asynchronous: bytes sent
before a revocation reaches the node must still be reported and billed.
Stopping a user never resets the counters or truncates the historical ledger.

WebSocket updates remain the normal control path. Every five minutes, both
standalone and machine-mode nodes request an unconditional REST configuration
and user snapshot, clearing ETags inside the polling path. A request received
during a poll remains pending for a later snapshot. Poll results that precede
a newer WebSocket state event are discarded, including same-value events.

A failed removal must retain the desired revoked state. If hot replacement
and restart both fail, the service stops the kernel until it can install the
authoritative user set; it never restores the withdrawn credentials. This
exceptional recovery can interrupt other connections on that node. Protocols
with native hot updates preserve other users' connections during normal
removals; the revoked user's final bytes remain in the accounting counters.

Deploy the matching panel and node fixes together. Restart the panel WebSocket
worker and queue workers after updating PHP, keep the scheduler running, and
roll out the new node binary to every runtime, including machine mode. This
change requires no schema migration or user-facing frontend rebuild.

## Delivery and recovery

The node sends an optional top-level `report_id` string to
`POST /api/v2/server/report`. Each batch gets a random 128-bit ID. Retries
retain the original ID and payload, while newly sampled bytes remain pending
for a separate batch. Only HTTP 200 with JSON `{"data":true}` acknowledges a batch.

Deploy the panel's transactional deduplication by `(node_id, report_id)` before
these nodes. Legacy panels may accept and ignore the optional field; that does
not prevent duplicate billing when a successful response is lost. Panel-side
transactional deduplication is not implemented by this node repository.

Both kernels expose service-lifetime cumulative counters, including across
Start/Reload/Stop. Tracker baselines therefore remain valid and pending bytes
are never reset at an instance replacement. Xray tracks removed-user counters
until the instance is closed and samples after draining it; replacement may
wait up to the existing five-second drain interval. SingBox shares counters
with draining instances and waits for their recycling during Stop.

Shutdown blocks new reports, waits for the in-flight worker, stops the kernel,
samples final counters, retries any older batch, then reports the final batch.
Reports use an independent shutdown context with a 90-second deadline rather
than the cancelled service context. Normal HTTP attempts have a 30-second
context. Service failures propagate through machine mode and the executable,
including configuration reload; an unsuccessful final report is not a clean
shutdown.

Before sending, accounting batches are written atomically to a checksummed
`report-<identity>.json` file in `kernel.config_dir`. The identity hashes the
panel URL and node ID. Accounting records contain report IDs and traffic bytes.
When destination logging is enabled, optional staged and deferred details can
also contain destination domains and IPs. Treat the spool as private. ACK
processing atomically updates the queue. A failed checkpoint replays the same
billing ID and byte counts.

Startup verifies the original checksums, identity and billing batches before
recovering any details. Unreadable, corrupt or mismatched accounting files
still fail startup and are preserved. Shutdown persists new tail bytes as a
separate batch before retrying older reports. Keep pending spool files in place.

### Clock rollback during access collection

Within each destination bucket the collector keeps the earliest and latest
observed seconds. On upgrade, the node orders reversed endpoints in verified
billing and access spools in memory. The next normal checkpoint or ACK advances
the queue. This also works when there are no outstanding billing batches.
No manual cache edits are needed. An archived file outside the active queue is
not loaded automatically. Never overwrite newer pending batches with a backup.

The panel allows entry times up to 300 seconds beyond the report observation.
When an interval cannot be used, its bytes remain in the billing budget and
appear as unknown destination traffic with partial coverage. Invalid optional
reports that still fail validation are logged and excluded from billing replay.
Temporary failures writing valid details still use the deferred queue.

The executable allows 120 seconds for shutdown and the installed systemd unit
allows 130 seconds. Existing units need the updated timeout applied separately.
Hard termination can still lose bytes sampled after the last durable batch;
persistent disk errors prevent durable recovery and return an explicit error.
