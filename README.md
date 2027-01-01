# pill-signal

`pill-signal` reads, searches and sends Signal messages from the command line,
as a linked device on your own account. It keeps your messages in a local
SQLite database, so reading and searching work offline.

It is built on [signalmeow](https://github.com/mautrix/signal) and Signal's own
[libsignal](https://github.com/signalapp/libsignal), compiled from source. It is
not made or endorsed by Signal.

- Talks to Signal's servers and nothing else: no telemetry, no update check, no
  webhooks, no listening port.
- Works with accounts that have no phone number.
- Never sends a read receipt or a typing notice.
- Disappearing messages disappear here too, with their files.

## Link an account

```
pill-signal auth --device-name "Pill on my laptop"
```

This prints an address that starts with `sgnl://linkdevice`. Show it as a QR
code and scan it on your phone: Signal > Settings > Linked devices > Link a new
device. A new address is printed every 45 seconds until one is scanned.

If you choose *Transfer message history* on the phone, your messages come over,
with files from the last 45 days. If that fails, `sync --follow` keeps trying;
`auth status` says in `history_synced` whether they are in. Steps are printed to
stderr:

```
PILL_SIGNAL_PHASE=waiting_scan
PILL_SIGNAL_PHASE=linked
PILL_SIGNAL_PHASE=transferring_history messages=1200
PILL_SIGNAL_PHASE=ready
```

A failure prints `PILL_SIGNAL_ERROR=<code>`.

## Use it

```
pill-signal sync --follow --quiet              # keep the store current
pill-signal chats list
pill-signal messages list --chat +15550101
pill-signal messages search "invoice"
pill-signal contacts resolve @ann.42
pill-signal groups list
pill-signal media download --message <id> --output /tmp/photo.jpg

pill-signal send text --to +15550101 --message "On my way"
pill-signal send file --to @ann.42 --file /tmp/plan.pdf --caption "The plan"
pill-signal react  --to <chat> --target <timestamp> --emoji 👍
pill-signal edit   --to <chat> --target <timestamp> --message "On my way now"
pill-signal delete --to <chat> --target <timestamp>

pill-signal auth status
pill-signal auth logout
```

`messages search` finds messages that have every word given, each from its start.
In scripts written without spaces, such as Chinese, Japanese and Thai, and in
Korean, it finds any part of a text.

A chat or person can be given as an ACI (Signal's account id), a phone number,
an `@username` or a group id. To send to a phone number, start it with `+` and the
country code. A message's `timestamp` is what replies, edits,
reactions and deletions name it by.

`--store <dir>` picks the account's folder, so each account has its own.
`pill-signal --help` lists every flag.

### JSON

With `--json` every command prints one line:

```
{"success":true,"data":{…}}
{"success":false,"data":null,"error":"…","code":"NOT_FOUND"}
```

`messages list --asc --after <time>` reads forward. When `has_more` is true, pass
`next_after` as the next `--after`: no message is skipped, even if several share
a time, so a page can be a little longer than `--limit`.

### Read-only

`SIGNAL_READONLY=1` or `--read-only` refuses every command that sends, changes the
account or connects, before any file is opened. Neither can turn the other off.
What stays allowed: `auth status`, the `list`, `search` and `resolve` commands,
and `media download`, which then replaces no file.

### Exit status

| Status | Code | Meaning |
| --- | --- | --- |
| 0 | | Done |
| 1 | `INTERNAL` | Something else went wrong |
| 2 | `USAGE` | The command line is wrong |
| 3 | `READ_ONLY` | Refused in read-only mode |
| 4 | `NOT_LINKED` | No account is linked |
| 5 | `STORE_LOCKED` | Another pill-signal is using the store |
| 6 | `NOT_FOUND` | No such message, file, person or group |
| 7 | `REFUSED` | Signal or this tool does not allow it |
| 10 | `RATE_LIMITED` | Signal is limiting the account |
| 11 | `NETWORK` | Signal could not be reached |
| 12 | `TIMEOUT` | Not done in time. A message was not sent and will not be |
| 13 | `OUTCOME_UNKNOWN` | Signal did not confirm: check the chat before sending again |
| 40 | `SESSION_REVOKED` | Signal unlinked this device: link it again, retrying does not help |
| 41 | `DEVICE_LIMIT_REACHED` | The account already has 5 linked devices |
| 42 | `LINK_EXPIRED` | No code was scanned in time |
| 43 | `LINK_REJECTED` | Signal refused the link |
| 44 | `RELINK_REQUESTED` | The phone asked to start the link over |

After status 40 the store also holds a file named `SESSION_REVOKED`.

## How it behaves

**One connection.** Signal allows a linked device one connection, so one process
holds the store's lock at a time. While `sync` runs, `send`, `edit`, `react` and
`delete` hand their message to it through the database. Reading needs no lock.

**Disappearing messages.** A message is removed when its timer has run since it
was sent. Signal's apps start an incoming message's timer when you read it, so a
message can go here before it goes on your phone, and never after. `sync` removes
expired messages and files every 30 seconds, and every read leaves them out even if
`sync` has not run. Logging out or losing the link removes all messages with a
timer, since nothing would be left running to do it later. Other messages stay
readable; after logging out, without people's names.

**View-once messages** are noted as received. Their content is never fetched.

**Edits and deletions** work on your own messages for 24 hours, as in Signal's
apps.

**Files** up to 100 MB are cached as they arrive.

## Build

Needs Go 1.27, Rust through rustup, a C++ compiler, CMake, protoc and libclang.

```
scripts/build-libsignal.sh     # compiles libsignal_ffi.a into .lib, once
scripts/test.sh                # vet, and test with the race detector
scripts/build-binary.sh ./pill-signal
```

`scripts/build-release.sh dist` makes the release archive for this machine. On
Linux it needs only Docker.

To move to a newer libsignal, update `go.mau.fi/mautrix-signal` in `go.mod` and
`scripts/libsignal.env` together: the bindings are made for one exact version, and
CI fails if the two differ.

## License

[AGPL-3.0](LICENSE), as are signalmeow and libsignal.
