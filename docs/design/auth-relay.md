# Authentication: relaying SCRAM through the proxy

Status: milestone 1.

Understudy sits between clients and the primary, so every login passes through it. It doesn't authenticate clients itself. It relays the primary's SCRAM exchange unchanged, and to make channel binding work it presents the primary's own certificate.

## Why relay

The alternative is to terminate authentication at the proxy: check the client's password against a copy of the verifiers, then log in to the primary with credentials of the proxy's own. That needs a password store that matches the primary's roles, a way to keep it in step when passwords change, and a second set of credentials with every role's privileges. It also changes who the primary thinks is connected, which breaks role-based privileges, `current_user` and the audit trail.

Relaying avoids all of that. The proxy dials the primary when the client's startup message arrives, sends the client's startup parameters, and copies authentication messages in both directions until the primary sends `AuthenticationOk`. The client proves its password to the primary, not to the proxy, and the proxy never sees a password or a verifier.

The session decodes only the primary's `Authentication*` messages, to know when authentication ends. The client's `'p'` messages (password, SASL initial response, SASL response) are relayed as original bytes and never decoded, so the proxy doesn't need to know which SASL step comes next ([internal/session/relay.go](../../internal/session/relay.go)).

## The channel binding problem

`SCRAM-SHA-256-PLUS` binds the login to the TLS connection it runs on. With the `tls-server-end-point` binding type, both sides hash the server certificate that the client saw during the TLS handshake, and the client includes that hash in the message its proof signs. The server computes the same hash from its own certificate and rejects the proof if they differ. That's what stops a machine in the middle from relaying a login: it would have to present the real server's certificate.

A proxy is a machine in the middle. Its client leg and its primary leg are two TLS connections. If the proxy presents its own certificate, the client hashes that one, the primary hashes its own, and every `PLUS` login fails.

Removing `SCRAM-SHA-256-PLUS` from the mechanism list doesn't help. A libpq client with the default `channel_binding=prefer` then sends the `y` flag, which means "I support channel binding, but I think the server doesn't". Postgres treats that as a downgrade attack, because it did offer `PLUS` over TLS, and fails the login (the `y` case in `read_client_first_message`, `src/backend/libpq/auth-scram.c`). So stripping `PLUS` would break logins for default libpq clients, which is most clients.

## The fix: present the primary's certificate

`tls-server-end-point` hashes the certificate, not anything about the TLS session. If the proxy's client leg presents the primary's certificate, the client's hash and the primary's hash are of the same certificate, and the binding matches. `SCRAM-SHA-256-PLUS` then passes through the proxy unchanged, including with `channel_binding=require`.

The config names the certificate and key under `primary.cert_file` and `primary.key_file` ([internal/frontend/tls.go](../../internal/frontend/tls.go)). The proxy's leg to the primary verifies the primary against `primary.ca_file` and `primary.server_name`, so a proxy pointed at the wrong server fails its TLS handshake before any client credential crosses it.

## What the proxy host holds as a result

- **The primary's TLS private key.** Anyone with it can impersonate the primary to clients. The config loader refuses a key file readable by group or others. The proxy already sees every query and result in clear, so the key doesn't widen what a compromised proxy host can read, but it does let an attacker keep impersonating the primary after the proxy is gone. Rotate the certificate when the proxy is retired.
- **No passwords.** Logins stay end to end between the client and the primary.

## What clients see

- **Hostname.** Clients with `sslmode=verify-full` check that the certificate names the host they dialed. They must reach the proxy through a name on the primary's certificate, for example by pointing that DNS name at the proxy, or the certificate must also list the proxy's name.
- **TLS only.** A startup message without TLS gets FATAL 28000. Without TLS there's no channel binding to protect, but there'd also be no encryption between the client and a proxy that may run on another host.
- **Cancel keys.** In the primary's `BackendKeyData` the proxy keeps the process ID and replaces the secret with a random one it issues. A `CancelRequest` with that key, in plain text or over TLS, is looked up and sent to the primary over a new TLS connection with the primary's real secret ([internal/frontend/cancel.go](../../internal/frontend/cancel.go)). Keeping the process ID means `pg_backend_pid()` and the self-filtering of `NOTIFY` messages still match what drivers expect.
- **Protocol 3.0.** The proxy speaks protocol 3.0 to both sides and answers a request for 3.2 with `NegotiateProtocolVersion`. A Postgres 18 primary therefore issues 4-byte cancel secrets through the proxy, where it would issue 32-byte ones directly.

## Not supported

- **Client certificate authentication.** The client's certificate would have to reach the primary, and only the client holds its key.
- **GSSAPI encryption.** `GSSENCRequest` is answered `N`, and the client falls back to TLS.
- **Managed Postgres services**, where the operator can't obtain the server's private key.

## Evidence

- [test/integration/proxy_test.go](../../test/integration/proxy_test.go), `authentication`: pgx and psql log in through the proxy with `channel_binding=require` (which fails unless the exchange used `SCRAM-SHA-256-PLUS` end to end) and with `channel_binding=disable`, using `sslmode=verify-full`.
- [internal/frontend/frontend_test.go](../../internal/frontend/frontend_test.go): `SSLRequest`, direct TLS with ALPN, `GSSENCRequest`, plain-text refusal, and cancel requests in plain text and over TLS.
