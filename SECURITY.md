# Security

Report a vulnerability through
[GitHub's private reporting](https://github.com/pill-tech/pill-signal/security/advisories/new),
not a public issue.

## What pill-signal connects to

Only Signal's servers, over TLS pinned to Signal's own certificate authority:

| Host | For |
| --- | --- |
| `chat.signal.org` | Linking, messages, keys, profiles |
| `grpc.chat.signal.org` | Looking up a username |
| `storage.signal.org` | The encrypted contact list and groups |
| `cdn.signal.org`, `cdn2.signal.org`, `cdn3.signal.org` | Encrypted files and the history transfer |
| `cdsi.signal.org` | Finding the account for a phone number not in your contacts |

It opens no port, runs no other program, sends no telemetry and never updates
itself.

## What is on disk

The store folder is `0700` and its files `0600`. It holds the device's private
keys and your messages in the clear, as Signal Desktop's folder does for anyone who
can read your files. Use disk encryption, and treat the folder like a password.

Removed messages are overwritten in the database and its search index
(`secure_delete`). The write-ahead log is emptied within 30 seconds while `sync`
runs, later if another program is reading the store just then, and otherwise when
the store is next used. This cannot reach copies made by backups or snapshots of the file system, or old blocks
an SSD keeps.

When Signal unlinks the device, its keys, everything secret of the account and all
messages with a timer are removed at once.

Logs go to stderr and never include message text.

## Cryptography

All of it is Signal's own libsignal, at the version and commit in
`scripts/libsignal.env`, compiled from source for every release. No prebuilt
libsignal is downloaded. The protocol around it is signalmeow, pinned in `go.mod`
and checked against `go.sum`.
