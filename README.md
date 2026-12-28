<h1 align="center">yoink</h1>

<p align="center">A zero-setup shared clipboard for your local network.</p>

<p align="center">
  <a href="https://github.com/romnn/yoink/actions/workflows/build.yaml"
    ><img
      alt="build status"
      src="https://img.shields.io/github/actions/workflow/status/romnn/yoink/build.yaml?branch=main&label=build"
  /></a>
  <a href="https://github.com/romnn/yoink/actions/workflows/test.yaml"
    ><img
      alt="test status"
      src="https://img.shields.io/github/actions/workflow/status/romnn/yoink/test.yaml?branch=main&label=test"
  /></a>
  <a href="https://deps.rs/repo/github/romnn/yoink"
    ><img alt="dependency status" src="https://deps.rs/repo/github/romnn/yoink/status.svg"
  /></a>
</p>

Run `yoink` on two machines in the same WLAN/LAN (say, a MacBook and a Linux
box), open the local web UI on each, and share text between them. No server,
no account, no pairing dance by default: devices find each other via mDNS,
trust the LAN, and every device ends up with the same in-memory shared history.

## Install

Pick one:

```sh
# With Homebrew, on macOS and Linux
brew install --cask romnn/tap/yoink

# From source, which compiles it and takes a few minutes
cargo install --locked --git https://github.com/romnn/yoink yoink
```

## Quick start

```sh
yoink                # serves the UI on http://localhost:7679
yoink --no-open      # same, but does not open the browser for you
```

Start it on a second device on the same network. Each device's UI lists the
other under **Devices**. By default, yoink trusts devices on your LAN and uses
manual sharing: paste text into the box and click **Share**. Use `--mode
auto-share` to automatically share copied text, or `--mode mirror` for a full
two-way clipboard mirror. Use **Block** for a device you do not want to sync
with, or start with `--require-pairing` to switch to an explicit pair/unpair
allowlist.

Blocking removes what the device has shared and keeps out what it shares later,
even when another device passes it on to you. It does not keep what you share
away from the blocked device as long as one of your other devices still syncs
with it, so block it there as well. The same goes for a device you have not
paired under `--require-pairing`.

## Rooms

Besides the personal devices view, any URL is a **room**: open
`http://localhost:7679/r/standup` (or just type `/standup` — it redirects)
and the room exists; anyone on the same network running yoink can open the
same path on their own instance and is in. No pairing, no invites — rooms
show up under "Rooms on this network" on every instance for one-click join,
and several rooms can be active at once.

Under `--untrusted`, yoink still lets you join and use rooms, but it does not
advertise your joined room names over mDNS. You connect to everyone in the room
whose yoink does advertise it. Two devices that both run with `--untrusted`
cannot see each other's rooms, so they never meet in one.

Rooms are deliberately different from device sharing: your OS clipboard is
**never** captured into a room or auto-applied from one. Everything in a room
was put there on purpose, so an open-join space stays safe. Each room keeps
its own in-memory feed while yoink is running; restarting starts clean. The
**Copy** button on any room entry still puts it straight on your local
clipboard.

## Opening yoink on your phone

The web UI normally answers only the machine yoink runs on. To use it from a
phone or another device on the same network:

```sh
yoink --remote-ui          # secret link + QR code
yoink --remote-ui --no-qr  # same, without the QR code in the terminal
yoink --remote-ui=open     # no secret: anyone on your network gets in
```

`--remote-ui` prints a secret link per network address, plus a QR code for
the most likely one; the local web UI shows the same under **Open on phone**.
Scanning it sets a cookie in the phone's browser, so later visits need no
link. The secret changes every time yoink restarts, and anyone who has the
link can read and share from your yoink, so treat it like a password; it
travels over plain HTTP, so only use it on networks you trust.
`--remote-ui=open` skips the secret entirely; under `--untrusted` it falls
back to the secret link.

### Trying it on a single machine

Two instances can run side by side — handy for kicking the tires:

```sh
yoink --port 7679 --config-dir /tmp/yoink-a --name alpha
yoink --port 7680 --config-dir /tmp/yoink-b --name beta
```

Open both UIs and text shared on one appears on the other in real time. Add
`--require-pairing` to both commands if you want to exercise the pair/unpair
flow locally.

## How it works

- **Discovery** — every instance registers `_yoink._tcp.local.` over
  mDNS/DNS-SD and browses for others. Found peers show up in the UI within a
  few seconds.
- **Trust model** — by default, every discovered device on the LAN is trusted
  unless you explicitly block it. `--require-pairing` flips the personal
  clipboard to a persisted allowlist where both devices must pair each other.
  Pairing remembers the other device's key, so nobody else on the network can
  take its place. When you pair, compare the key the web UI shows for the
  device with the one it shows for itself.
  `--untrusted` is a conservative preset for networks you do not control:
  strict pairing, manual share mode, and no mDNS advertisement of your joined
  room names.
- **Encryption** — a device's id is its public key. Every connection starts with
  a [Noise](https://noiseprotocol.org) handshake in which both devices prove
  that they own their id, and is encrypted from then on.
- **Sync** — a history is a set of entries, and every device keeps the newest
  200 of them, or fewer when they add up to more than 4 MiB. Peers hand each
  other single entries over a WebSocket, first the ones they hold and then
  each new one, so copies made on several machines at once end up in the same
  history everywhere — even across temporary disconnects and through a device
  in between.
- **Local UI & API** — each instance serves a small web UI from its own port.
  Everything except the peer sync endpoint is restricted to loopback, so
  other machines on the LAN can sync with you but cannot read your history or
  flip your settings — unless you let them in with `--remote-ui`.

## Workspace layout

| crate                    | what it does                                        |
|--------------------------|-----------------------------------------------------|
| `crates/yoink-core`      | bounded clipboard history, entries, shared types    |
| `crates/yoink-discovery` | mDNS register + browse (`mdns-sd`)                  |
| `crates/yoink-clipboard` | OS clipboard watch/write (`arboard`)                |
| `crates/yoink-sync`      | peer WebSocket sync protocol, trust model, dialing  |
| `crates/yoink-server`    | axum HTTP server, web UI, `/sync` endpoint          |
| `crates/yoink`           | the `yoink` binary: CLI, config, app event loop     |

## Notes & limitations

- Text only for now, and at most 1 MiB per text: a longer one is not shared,
  and the web UI says so.
- Peers trust the LAN by default: any device on it may join in, so only use the
  default mode on networks you trust.
- Devices with yoink versions that speak different sync protocols refuse each
  other, so update all of them together.
- Text that a password manager or browser marked as confidential when copying it
  is never captured. To share it, paste it into the UI.
- Clipboard watching polls every 400 ms in `auto-share` and `mirror` modes,
  so a copy can take up to half a second to appear remotely.
- On Wayland, compositors that let programs watch the clipboard, such as KDE,
  Sway and Hyprland, tell yoink of each copy at once. On others yoink goes
  through Xwayland.
- State lives in your platform config dir (`~/.config/yoink` on Linux):
  `config.toml` (name, paired devices, blocked devices, and joined rooms) and
  `device.key` (the secret this device proves its identity with; keep it
  private). Clipboard history is not persisted.

## License

MIT, see [LICENSE](LICENSE).
