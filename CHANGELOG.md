# Changelog

All notable changes to `webpatser/resonate-upstream` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.1] - 2026-11-27

### Changed

- `#[\Override]` on every method that overrides a parent method or implements an interface method.

## [0.1.0] - 2026-11-23

Initial release. Requires PHP 8.6, Laravel 13, `webpatser/resonate` `^1.4` and `webpatser/fledge-fiber` `^13.43.0.3`.

### Added

- `UpstreamPlugin`: a Resonate server plugin, registered in `config/reverb.php` under `servers.reverb.plugins`, that keeps one connection per source in `config/resonate-upstream.php`. `boot()` awaits nothing and starts one fiber per source; a broken source is logged and disabled without affecting the others or the server.
- Two outlets per source: `publish` broadcasts each message on a Resonate channel through `PluginContext::broadcast()`, `dispatch` queues a job that fires `Events\UpstreamMessageReceived` (`source`, `event`, `payload`, `arguments`, `receivedAt`) in a queue worker.
- Outlets that never hold up the connection: each has its own fiber, a bounded buffer (`buffer`, default 1000, oldest dropped first) and a time-out per broadcast or push (`outlet_timeout`, default 5 s). Drops, stalls and failures are logged at most once a minute.
- `Events\UpstreamConnected` (`source`, `connectedAt`, `reason`), queued after every connect and reconnect (`connected`) so the application can do a full sync. It is never dropped from the buffer, and the dispatch outlet queues one more (`recovered`) once it moves again after it dropped or failed to queue messages.
- Refusal of the `sync`, `deferred` and `background` queue drivers, also behind a `failover` connection: the dispatch outlet of that source stays off and an error is logged.
- `UpstreamStatus::alive()`, `isAlive()` and `lastBeat()`: a heartbeat in the owner record, renewed every `ownership.interval` seconds and marked connected only while the connection is up and the main outlet (dispatch, else publish) delivers. A push running for twice `outlet_timeout`, a failed latest push or a dropped message marks it not connected; a disconnect does so at once; it expires after `heartbeat.ttl` seconds.
- `UpstreamStatus::fake()` and `set()` for application tests.
- Ownership for `resonate:reload` through a lease in the cache. Processes rank by boot time, so the newest process wins also after a cache flush. An older process closes its connection only once the newer one reports itself connected, and takes the source back with a new connection once the newer one's lease expires. Checks run every `ownership.interval` seconds with 10 percent jitter; every cache call times out after one interval, and a failed or timed-out call changes nothing.
- `Contracts\RoomResolver::rooms(string $source)` for dynamic Socket.IO rooms, asked at connect and every `rooms.interval` seconds (the plugin's only tick).
- `SocketIo\Client` (Socket.IO v4, Engine.IO 4 over websocket: handshake, joins and leaves, pongs, a `pingInterval + pingTimeout` watchdog) and a plain websocket driver (JSON decoded, other frames as `['raw' => $frame]`, websocket pings every `ping_interval` seconds of silence, optional `idle_timeout`). A websocket source without both is refused.
- Reconnects with a backoff that only starts over after a connection lasted `reconnect.reset_after` seconds; a Socket.IO `41` or `44` counts as a failed attempt. A 4xx refusal of the upgrade, and five connections in a row that did not last, wait `reconnect.refused` seconds and log one error.
- One `info` line per source when it starts, takes the source, connects, hands over, takes it back and stops, written to `log_channel` or the default channel.
- `resonate-upstream:listen {source} {--dump} {--rooms=} {--duration=}`: runs a driver outside Resonate and prints its messages, writing and publishing nothing.
- `Contracts\ConnectorFactory::connector(Transport\ConnectionSpec $connection)`, built from public types only.
- Fakes in `Testing`: `FakeTransport`, `FakeConnector` and `FakeConnectorFactory`.

[0.1.1]: https://github.com/webpatser/resonate-upstream/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/webpatser/resonate-upstream/releases/tag/v0.1.0
