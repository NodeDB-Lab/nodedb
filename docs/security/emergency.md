# Emergency Lockdown

`EMERGENCY LOCKDOWN` stops every request that does not come from a superuser or an internal service. It holds on every node, can survive a restart, and has several ways out.

```sql
EMERGENCY LOCKDOWN REASON 'incident' [PERSIST | TRANSIENT]
EMERGENCY UNLOCK
SHOW EMERGENCY
```

Both statements need a superuser. A lockdown needs two superusers by default: the first statement waits for a second superuser to repeat it (`two_party_require_for`).

## What a lockdown stops

While a lockdown is on, a request from any identity that is not a superuser or an internal service is refused with SQLSTATE `42501`. The message names the reason and says only a superuser can run requests until `EMERGENCY UNLOCK`.

| Door | Behaviour |
|---|---|
| pgwire, simple and extended query | An open connection stays open. Its next statement is refused. |
| Native, RESP, ILP, OTLP, sync writes, WebSocket SQL, NDJSON | Refused at request admission. |
| HTTP routes that take an identity | Refused when the identity resolves. |
| SSE, CDC, WebSocket and `LIVE SELECT` feeds | End at their next recheck. |
| RESP `SUBSCRIBE` and `PSUBSCRIBE` | Refused at the start and closed on the next message. |
| Sync sessions | End before a frame reaches a handler. |

The check runs before engine dispatch, so it covers every engine through every door.

## What stays open

- Cluster traffic (SWIM, QUIC, Raft) and the mirror listener use internal identities.
- Background jobs (triggers, schedules, view refresh, event plane) keep running.
- `/healthz`, `/health/live` and `/health/ready` take no identity and return no data.
- `/health/drain` and `/metrics` need a login, so a non-superuser is refused.
- A native chunk stream that is already sending is not cut. The next request on that connection is refused.
- A non-superuser can still log in. Every later request is refused.
- A statement that is already running when the lockdown starts finishes.

## Modes

| | `PERSIST` (default) | `TRANSIENT` |
|---|---|---|
| Scope | Every node | The node that ran the statement |
| Storage | The system catalog | Memory |
| Restart | Held. A node that cannot read the stored lockdown starts locked. | Cleared |

`[emergency] lockdown_default_mode` sets the mode of a statement that names none.

## Ways out

| Way | Needs |
|---|---|
| `EMERGENCY UNLOCK` | A superuser login. A persisted unlock needs a Raft commit. |
| `EMERGENCY UNLOCK WITH KEY '<key>'` | A superuser login and the recovery key. |
| `POST /v1/emergency/unlock` | The break-glass key. No login. Works without quorum on that node. |
| `NODEDB_EMERGENCY_IGNORE_LOCKDOWN=1` | Host access. One boot only. |
| Restart | Host access. `TRANSIENT` only. |

### Break-glass

Set `[emergency] break_glass_key_file` to a file with a key of 32 bytes or more, mode `0600`. The server refuses a shorter key at start.

```sh
head -c 48 /dev/urandom | base64 > /etc/nodedb/break-glass.key
chmod 600 /etc/nodedb/break-glass.key
curl -X POST -H "Authorization: BreakGlass $(cat /etc/nodedb/break-glass.key)" \
  https://node:6480/v1/emergency/unlock
```

- The route takes no login, so the lockdown does not stop it.
- The server reads the key file on each call. A rotation is a file swap.
- A peer outside `break_glass_allow_from` gets `404`. The default is loopback.
- A peer that is not loopback must use TLS.
- After `break_glass_max_failures` wrong keys inside 15 minutes, the peer is refused for 15 minutes, even with the right key.
- Each call writes an audit record with the peer address. The key is never logged.
- The release works on the node you call. It clears the node first, then asks the cluster for up to 5 seconds. The response field `replicated` says whether the cluster took it. With no quorum, call each remaining node.

### Recovery key

`EMERGENCY SET RECOVERY KEY` generates 32 random bytes, shows them once as 64 hex characters, and stores only an Argon2id hash on every node. A new key replaces the old one. Store the key offline, with someone other than the superuser who set it.

`EMERGENCY UNLOCK WITH KEY '<key>'` unlocks. These conditions hold.

| # | Condition | Default |
|---|---|---|
| 1 | The caller is a superuser login, not an API key | On |
| 2 | A lockdown is active | On |
| 3 | The key matches | On |
| 4 | Five wrong keys from one user lock that user for 15 minutes, and each is audited | On |
| 5 | A successful unlock removes the key | On |
| 6 | The lockdown has lasted `recovery_min_lock_secs` | Off (`0`) |
| 7 | The unlocker is not the superuser who set the lockdown (`recovery_distinct_actor`) | Off |
| 8 | The statement comes from an address in `recovery_allow_from` | Off (empty list) |
| 9 | The key is no older than `recovery_key_max_age_days` | Off (`0`) |
| 10 | A second eligible superuser repeats the statement (`recovery_require_second_approver`) | Off |

Conditions 7 and 10 need two eligible superusers. With fewer, the unlock runs without them and the audit record says so.

Condition 8 reads the client address of the pgwire, native or HTTP connection. A non-empty list refuses a statement whose address is unknown, such as one sent over a WebSocket after the upgrade. A refusal is audited with the address.

With `unlock_requires = "superuser+recovery_key"`, a plain `EMERGENCY UNLOCK` is refused.

The recovery key has two limits:
- `EMERGENCY SET RECOVERY KEY` is refused while a lockdown is active, and a key set after a lockdown began cannot unlock it. Set the key before the lockdown.
- Any superuser login can replace the key outside a lockdown. The change needs no old key and no second approver.

When the node needs the key and no usable key exists (none set, or older than `recovery_key_max_age_days`), the exit is break-glass or the one-boot override. A plain `EMERGENCY UNLOCK` stays refused.

### One-boot override

Start the node with `NODEDB_EMERGENCY_IGNORE_LOCKDOWN=1`. The node starts open for that boot and writes an audit record. The stored lockdown stays in the catalog, so the next boot without the variable locks the node again. Clear the lockdown with `EMERGENCY UNLOCK` once the node is up.

## One superuser and two superusers

A fresh install has one superuser, and a lockdown works with that one superuser. The audit record says "degraded: fewer than two eligible superusers". A lockdown asks for a second superuser only when two eligible superusers exist.

A superuser who is the only guard can be forced to lock or unlock. For production, create a second superuser whose credentials are sealed and kept offline.

### Two-person mode

Two-person mode turns on when `require_two_superusers = true` AND two eligible superusers exist. With the tick set and one superuser, the node starts, logs a warning and `SHOW EMERGENCY` reports "tick set, only N eligible superuser(s), two-person mode inactive".

While two-person mode is on:
- A lockdown needs two eligible superusers.
- Dropping, demoting or revoking a superuser is refused when fewer than two eligible superusers would remain.
- A new or promoted superuser is pending for `superuser_cooling_hours` (default 24). It has full powers. It does not count as eligible: not as a second approver, not for the last-two rule.

No SQL statement turns two-person mode off. Remove the tick from the config and restart the node. That needs host access, so a rogue superuser cannot switch it off by removing the other superusers.

The cooling period starts at the instant the superuser role is first granted, a value that is replicated with the user record. Each node compares it with its own clock.

## Bans reach every node

`BLACKLIST AUTH USER`, `BLACKLIST IP`, `BLACKLIST AUTH USERS WHERE ...` and `UNBLACKLIST` go through the metadata Raft group. Every node writes the ban row, installs the entry and, with `WITH KILL SESSIONS`, ends the matching sessions on its own connections. A node that joins late reads the bans from the catalog image.

## Config

```toml
[emergency]
lockdown_default_mode    = "persist"                    # or "transient"
break_glass_key_file     = ""                           # empty: break-glass is off
break_glass_allow_from   = ["127.0.0.1/32", "::1/128"]
break_glass_max_failures = 5
two_party_require_for    = ["EMERGENCY LOCKDOWN", "IMPERSONATE", "DROP TENANT"]
require_two_superusers   = false
superuser_cooling_hours  = 24
unlock_requires          = "superuser"                  # or "superuser+recovery_key"
recovery_min_lock_secs   = 0
recovery_distinct_actor  = false
recovery_key_max_age_days = 0
recovery_require_second_approver = false
recovery_allow_from      = []                           # empty: any source
```

Suggested setup for one superuser:
1. Create the break-glass file and keep a copy offline.
2. Run `EMERGENCY SET RECOVERY KEY` and store the key offline with someone else.
3. Set `unlock_requires = "superuser+recovery_key"`, `recovery_min_lock_secs = 300` and `recovery_key_max_age_days = 180`.
4. Run `SHOW EMERGENCY`.
5. Drill: `EMERGENCY LOCKDOWN REASON 'drill' TRANSIENT`, then unlock.

`SHOW EMERGENCY` prints the state, the reason, the mode, who set it and when, the configured defaults, the eligible superusers, two-person mode, the recovery key owner, and warnings (a pending superuser, an unmet tick, a boot that ignored a stored lockdown).

## Snapshots and joining nodes

A node that installs a metadata snapshot reloads the ban list and the lockdown row from the new catalog. A stored row locks the node. No row lifts a lockdown that came from a row and leaves a `TRANSIENT` one. The one-boot override keeps the node open.

The two-person record is local to each node. Each node reads `require_two_superusers` and its own eligible-superuser count at boot, so a node that joins later enrolls itself.

A plain `EMERGENCY UNLOCK` does not need a second superuser unless `two_party_require_for` lists it. `EMERGENCY UNLOCK WITH KEY` needs one superuser and the key, even when `two_party_require_for` lists `EMERGENCY UNLOCK`. Set `recovery_require_second_approver = true` to require a second superuser on the key path.
