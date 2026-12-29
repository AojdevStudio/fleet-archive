# Read-only machine metrics

Build on each Linux or macOS machine with Rust 1.93 or newer, a C compiler
and the repository lockfile. The binaries run in the foreground. They need
neither the dashboard nor a running scheduler. The test helper needs OpenSSL.

```sh
cargo build --locked -p fleet-metrics --bins
cargo test --locked -p fleet-metrics
```

The test starts both binaries on loopback, checks certificate and path
rejections, restarts the server and checks that the same probe recovers.
Run all commands from the repository root. If Cargo uses a custom target
directory, substitute it for `target` below.

## Disposable identities

Use a new private directory outside the checkout on each machine. The script
creates a one-day P-256 leaf and a dedicated one-day issuer, then deletes the
issuer key. Each invocation needs a new directory. The server certificate
has a DNS SAN and serverAuth. The reader certificate has clientAuth.

On the reader (for example, a MacBook) run once.

```sh
umask 077
D=$(mktemp -d)
sh crates/fleet-metrics/test-identity.sh client reader.test "$D/reader"
```

On each reporting machine, choose a distinct DNS alias for HOST
and set IP to that machine's Tailscale IPv4 address. These example values
also work for a single-machine run in the same shell with the same D.
On separate machines first set D with the two setup lines above.

```sh
HOST=node.test
IP=127.0.0.1
sh crates/fleet-metrics/test-identity.sh server "$HOST" "$D/$HOST"
```

Exchange **only the public issuer certificates** over an authenticated
channel. Give each reporter the reader's `$D/reader/ca.pem` at the same
relative path under its own D. Give the reader each reporter's
`$D/$HOST/ca.pem` under its corresponding alias. Create the receiving
directories first. Keep each `key.pem` on its original machine. For a
loopback run the files are already in place.

## Run

On each reporter, start the server. Use a path on the desired volume for
`--volume`. On macOS the data volume can be selected with `--volume "$HOME"`.

```sh
target/debug/metricsd --addr "$IP:9443" --host "$HOST" --volume / \
  --identity "$D/$HOST" --trust "$D/reader/ca.pem"
```

On the reader, set HOST and IP to the corresponding pair for each reporter.
For loopback use a second shell with the same D, HOST and IP. Run one probe
per reporter. To sample the reader too, issue a separate server identity
there and use loopback.

```sh
target/debug/probe --addr "$IP:9443" --host "$HOST" \
  --identity "$D/reader" --trust "$D/$HOST/ca.pem" --count 10 --retries 8
```

TLS 1.3 verifies the server name against its certificate independently of
the literal socket address. The server requires a client certificate from
the reader's dedicated CA. Use a new identity directory and repeat the
exchange after expiry. The network filter admits loopback or Tailscale
addresses (`100.64.0.0/10`, `fd7a:115c:a1e0::/48`). Non-loopback local
addresses must belong to `tailscale0` or a macOS `utun` interface carrying
a Tailscale IPv6 address. Keep clocks synchronized within three seconds.

Only `/v1/metrics` upgrades. The service shares one sampler across at most
eight connections and retains only the latest sample. A text or binary
application message from the client ends the connection. WebSocket control
frames are supported. A Ping is answered with a Pong, an unsolicited Pong is
ignored, and a Close is answered before the connection ends. Handshakes,
reads and writes have three-second deadlines, with 1 KiB frame and message
limits. No incoming command is accepted.

Each stdout line is a validated v1 JSON sample. The following line illustrates
the format with fictional values.

```json
{"v":1,"host":"node.test","seq":1,"ts_ms":1800000000000,"cpu_pct":12.5,"available_bytes":4294967296,"disk_free_bytes":8589934592}
```

The worker refreshes machine-wide CPU approximately once per second (0–100
percent of all logical CPUs). Available memory uses the worker's native
reading. Free disk is space available to the current user. Both are unsigned
byte counts. Capture time is Unix milliseconds. The sequence starts at one
per server process. A slow reader may see gaps.

To exercise recovery, interrupt the reporter after two frames and restart
it with the same arguments within the retry budget. The probe writes
`unavailable` to stderr and emits no cached reading. It retries once per
second after a failure and reports `reconnected` only after a fresh valid
sample. Sequence may restart on a new connection. Timestamps must increase
even across reconnects. The probe exits zero after the requested count,
or nonzero when retries run out (default zero retries). Stop the foreground
server with Ctrl-C and discard the temporary identities after the test.
