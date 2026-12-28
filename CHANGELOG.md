# Changelog

## Unreleased

- **Other devices can no longer open connections without limit.** At most 64 from one address and 192
  in total are open at once.
- **yoink builds from source for the CPU it runs on.** `target-cpu=native` failed on CPUs with
  AVX-512 IFMA.
- **Nothing more reaches a device once you have blocked it, or a room once you have left it.** An
  entry that was just being sent could still arrive.

## v0.1.2

The first release with prebuilt binaries and a Homebrew cask.

- **Two devices that connect to each other at the same moment stay connected.** One of them could
  briefly report the other as disconnected.

## v0.1.1

The first tagged version. It has no prebuilt binaries.

- **Share text between the devices on your local network.** They find each other, and each serves
  a web UI on port 7679.
- **Choose how much is shared.** `--mode` takes `manual`, `auto-share` or `mirror`.
- **Meet in a room.** Everyone on the network who opens the same `/r/<name>` shares one feed.
- **Open the web UI on your phone.** `--remote-ui` prints a secret link and a QR code.
- **Every connection is encrypted, and every device proves its identity with a key.**
  `--require-pairing` syncs only with devices you paired, and `--untrusted` is the preset for
  networks you do not control.
- **Text that a password manager marks as confidential is never captured.**
