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

### One-boot override

Start the node with `NODEDB_EMERGENCY_IGNORE_LOCKDOWN=1`. The node starts open for that boot and writes an audit record. The stored lockdown stays in the catalog, so the next boot without the variable locks the node again. Clear the lockdown with `EMERGENCY UNLOCK` once the node is up.

## Config

```toml
[emergency]
lockdown_default_mode    = "persist"                    # or "transient"
break_glass_key_file     = ""                           # empty: break-glass is off
break_glass_allow_from   = ["127.0.0.1/32", "::1/128"]
break_glass_max_failures = 5
two_party_require_for    = ["EMERGENCY LOCKDOWN", "IMPERSONATE", "DROP TENANT"]
```

`SHOW EMERGENCY` prints the state, the reason, the mode, who set it and when, the configured defaults, and a warning when this boot ignored a stored lockdown.
