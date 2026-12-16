<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://phoenix-mesh.github.io/brand/mark-for-dark.svg">
    <img src="https://phoenix-mesh.github.io/brand/mark-for-light.svg" alt="Phoenix" width="76">
  </picture>
</p>

<h1 align="center">Phoenix</h1>

<p align="center">
  A lightweight, IoC-based orchestrator that turns heterogeneous and legacy devices into one edge cluster.
</p>

<p align="center">
  <a href="https://github.com/Phoenix-Mesh/phoenix/actions/workflows/ci.yml"><img src="https://github.com/Phoenix-Mesh/phoenix/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/Phoenix-Mesh/phoenix/releases/latest"><img src="https://img.shields.io/github/v/release/Phoenix-Mesh/phoenix" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
  <a href="https://phoenix-mesh.github.io"><img src="https://img.shields.io/badge/docs-phoenix--mesh.github.io-e8581f" alt="Documentation"></a>
</p>

---

Instead of discarding older phones, tablets and laptops, Phoenix turns them into a cooperative
edge cluster. Each device runs a small native agent. **Phoenix Core**, this repository, is the
control plane. It registers devices, tracks their health from heartbeats, places each task on
the best eligible node with a transparent cost model, and recovers when a node disappears.

**Documentation: <https://phoenix-mesh.github.io>**

## Highlights

- **Heterogeneous by design.** Core depends only on interfaces, wired with Google Guice. A new
  hardware class, transport or placement policy plugs in through an interface and a binding,
  without changing the dispatcher.
- **Three transports, one lifecycle.** MQTT/TLS (recommended), HTTP pull and HTTP push share one
  attempt lifecycle, one timeout policy and one node identity table.
- **Secure MQTT/TLS.** A broker account and ACL per device, an enrollment token, session tokens,
  and results fenced to the attempt that produced them.
- **Failure-aware.** Separate delivery and execution timeouts, classified failures, `OFFLINE`
  detection from heartbeats, and bounded re-placement of work in flight.
- **Validated on real devices.** An Android 5.1 tablet, an Android 16 phone and a Linux machine,
  together over MQTT/TLS.

## Quick start

Requires **JDK 21**. Download `phoenix-<version>.zip` from the
[latest release](https://github.com/Phoenix-Mesh/phoenix/releases/latest), or build it:

```bash
git clone https://github.com/Phoenix-Mesh/phoenix.git
cd phoenix
./gradlew installDist
env JAVA_OPTS="-Dphoenix.advertiseAddress=127.0.0.1" ./build/install/phoenix/bin/phoenix
```

Then connect an agent and press <kbd>D</kbd> in the console to dispatch a task:

| To… | Read |
| --- | --- |
| Run Core and a Linux agent on one machine | [Quickstart](https://phoenix-mesh.github.io/start/quickstart/) |
| Set up the broker and real devices over MQTT/TLS | [Full MQTT/TLS lab](https://phoenix-mesh.github.io/start/lab-setup/) |
| Fix agents after the host's IP address changed | [My IP address changed](https://phoenix-mesh.github.io/guides/ip-change/) |
| Look up an error message | [Error messages](https://phoenix-mesh.github.io/troubleshooting/error-messages/) |
| See every `-Dphoenix.*` setting | [Core configuration](https://phoenix-mesh.github.io/reference/core-configuration/) |
| Understand placement, lifecycle and health | [Concepts](https://phoenix-mesh.github.io/concepts/architecture/) |

Use the launcher, not `./gradlew run`: the console needs a real terminal.

## Node agents

Each agent has its own repository and releases.

| Agent | Repository | Transports |
| --- | --- | --- |
| Android (5.0+) | [phoenix-android-agent](https://github.com/Phoenix-Mesh/phoenix-android-agent) | MQTT/TLS, HTTP pull |
| Linux (Java 11+) | [phoenix-linux-agent](https://github.com/Phoenix-Mesh/phoenix-linux-agent) | MQTT/TLS, HTTP push |
| Python reference | [`agents/python`](agents/python/README.md) | MQTT/TLS |

## Repository layout

| Path | Contents |
| --- | --- |
| `src/main/java/com/phoenix/` | `adapter`, `core`, `dispatch`, `model`, `net`, `net.mqtt`, `recovery`, `scheduler`, `tui` ([architecture](https://phoenix-mesh.github.io/concepts/architecture/)) |
| [`docs/`](docs) | Protocol specifications: [HTTP pull](docs/http-pull-protocol.md), [HTTP push](docs/linux-agent-protocol.md), [MQTT/TLS](docs/mqtt-agent-protocol.md) |
| [`deploy/mosquitto/`](deploy/mosquitto/README.md) | Broker configuration, ACL, and the `gen-certs.sh`, `renew-server-cert.sh` and `add-device.sh` scripts |
| [`agents/python/`](agents/python/README.md) | Python reference agent for the MQTT/TLS protocol |

## Building and testing

```bash
./gradlew clean build     # compile (warnings are errors), unit and integration tests, Javadoc
./gradlew installDist     # build/install/phoenix/bin/phoenix
```

The MQTT integration tests run against a real Mosquitto when `mosquitto`, `mosquitto_passwd` and
`openssl` are installed, and are skipped otherwise. Release history is in
[CHANGELOG.md](CHANGELOG.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the
[contributor guide](https://phoenix-mesh.github.io/project/contributing/) on the site.

## License

Phoenix is licensed under the [Apache License, Version 2.0](LICENSE).
