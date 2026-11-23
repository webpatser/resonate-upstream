# Resonate Upstream

A [Resonate](https://github.com/webpatser/resonate) server plugin that subscribes to external sockets (Socket.IO v4 or a plain websocket) and passes every message on to a Resonate channel, to your Laravel application through the queue, or both.

## What you get

- One long-lived connection per configured source, held by the Resonate server process, with reconnects and a backoff from 5 to 20 seconds that only starts over once a connection has lasted 30 seconds.
- Two outlets per source, each on or off:
  - **publish**: broadcast the message on a Resonate channel, straight from the server process.
  - **dispatch**: queue a small job that fires `UpstreamMessageReceived` in a queue worker, where your ordinary listeners handle it.
- `UpstreamConnected` after every (re)connect, and once more after the dispatch outlet lost messages, so the application can do a full sync for whatever it missed.
- `UpstreamStatus::alive()`, a heartbeat the application can read to fall back on polling while the socket is down or its messages do not get through.
- One connection per source across a `resonate:reload`, after a short overlap: the new process connects at once, the old one closes within one ownership interval plus the close period once the new one is connected. See [Reloads](#reloads) for the exact guarantees.
- `resonate-upstream:listen`, which runs the same driver outside Resonate and prints what arrives.

## What this is (and isn't)

- **No replay.** A message sent while a source is disconnected, or dropped by a full outlet buffer, is gone. React to `UpstreamConnected` with a full sync over the upstream's HTTP API; it also comes after the dispatch outlet dropped or failed to queue messages (see [Doing a full sync](#doing-a-full-sync-after-a-reconnect-or-lost-messages)).
- **One connection per source, on one node.** Ownership is coordinated through the cache, which covers a reload on one server. Several Resonate nodes behind a load balancer are not coordinated in v0.1.
- **Two protocols.** Socket.IO v4 (Engine.IO 4, websocket transport only, text frames, default namespace) and plain websocket text frames. No long-polling, no binary frames, no Socket.IO namespaces or acks.
- **No room in the message.** Socket.IO does not tell a client which room an event came from; route on the payload.

## Installation

```bash
composer require webpatser/resonate-upstream
php artisan vendor:publish --tag=resonate-upstream-config
```

## Registering the server plugin

In `config/reverb.php`, list the plugin under `servers.reverb.plugins`, alongside any others you have running:

```php
'servers' => [
    'reverb' => [
        // ...
        'plugins' => [
            \Webpatser\ResonateUpstream\UpstreamPlugin::class,
        ],
    ],
],
```

Restart Resonate (`resonate:reload` for a zero-downtime swap). The plugin does nothing until `config/resonate-upstream.php` defines a source.

## Configuring a source

```php
// config/resonate-upstream.php
'sources' => [
    'prices' => [
        'driver' => 'socketio',
        'url' => 'https://stream.example.com',
        'headers' => ['User-Agent' => 'example-app (+https://example.com)'],
        'rooms' => ['ticker'],
        'room_resolver' => null,
        'events' => ['price'],
        'publish' => ['channel' => 'private-upstream.prices', 'event' => 'upstream.message'],
        'dispatch' => true,
        'queue' => ['connection' => 'redis', 'name' => 'upstream'],
        'reconnect' => ['min' => 5, 'max' => 20, 'reset_after' => 30, 'refused' => 600],
    ],
],
```

Always send a `User-Agent` that identifies you: without one, the websocket client identifies itself as `fledge-fiber/http-client`.

## Configuration reference

### Shared keys

| Key | Default | Purpose |
|-----|---------|---------|
| `cache.store` | `RESONATE_UPSTREAM_CACHE_STORE`, else the default store | Cache store holding ownership and heartbeat. Must be fiber-safe in the Resonate process and shared with the processes that call `UpstreamStatus::alive()`. |
| `cache.prefix` | `resonate-upstream` | Key prefix: one record per source at `{prefix}:{source}:owner`. |
| `log_channel` | `RESONATE_UPSTREAM_LOG_CHANNEL`, else null | Log channel of the server plugin; null for the default channel. See [Logging](#logging). |
| `ownership.interval` | `5.0` | Seconds between ownership checks, spread by 10 percent either way so two processes never stay in step. Every check renews the owner's lease and heartbeat, and every cache call of a check times out after this many seconds. An older process closes its connection within this time after a newer one reports itself connected. |
| `heartbeat.ttl` | `40` | Seconds a lease and heartbeat stay valid without renewal. After that, `alive()` returns false and any live process may take the source over. Raised to at least `2 * ownership.interval + 1`. |
| `rooms.interval` | `30.0` | Seconds between room resolver refreshes. |
| `sources` | `[]` | The sources, keyed by a name of your choosing. |

### Keys per source

| Key | Default | Purpose |
|-----|---------|---------|
| `driver` | `socketio` | `socketio` or `websocket`. |
| `url` | required | Socket.IO: the server address (`https://host`); the Engine.IO query is added. A path on it replaces the engine path `/socket.io/`; unlike `io("https://host/ns")` in socket.io-client it is not a namespace (namespaces are not supported). Websocket: the full `ws://` or `wss://` url. |
| `headers` | `[]` | Request headers sent with every connect. |
| `rooms` | `[]` | Socket.IO rooms joined after every handshake, with `emit('join', room)`. |
| `room_resolver` | `null` | Class implementing `RoomResolver` that supplies additional rooms (Socket.IO). |
| `events` | `[]` | Socket.IO event names passed on; empty passes every event. |
| `publish` | `null` | `['channel' => ..., 'event' => 'upstream.message', 'app' => null]`, or `null` to switch the outlet off. `app` is the Resonate app id; null for the only configured app. |
| `dispatch` | `true` | Whether the dispatch outlet queues events. |
| `queue.connection` | `null` | Queue connection for the dispatch outlet; null for `queue.default`. |
| `queue.name` | `null` | Queue for the dispatch outlet; null for the connection's default queue. |
| `reconnect.min`, `reconnect.max` | `5`, `20` | Reconnect backoff bounds in seconds; the delay doubles per failed attempt. |
| `reconnect.reset_after` | `30` | Seconds a connection must stay up before the backoff starts over. A connection that ends sooner, or that the server ends with a Socket.IO disconnect (`41`) or connect error (`44`), counts as a failed attempt. |
| `reconnect.refused` | `600` | Seconds to wait after the upstream answers the websocket upgrade with a 4xx other than 408 and 429 (for example 401, 403, 404), and after five connections in a row that completed their handshake but ended within `reconnect.reset_after` seconds or with a `41` or `44`. Each such wait logs one error. |
| `connect_timeout` | `15` | Seconds for TCP, TLS and the websocket upgrade together. |
| `idle_timeout` | `null` | Websocket only: close and reconnect after this many silent seconds; null leaves it to `ping_interval`. Socket.IO always uses the server's `pingInterval + pingTimeout`. |
| `ping_interval` | `10` | Websocket only: seconds of silence before a websocket ping. The connection is closed once three pings in a row went unanswered, so a half-open connection ends after about four intervals plus 3 seconds. `null` turns the pings off; a websocket source with `ping_interval` and `idle_timeout` both null is refused, because it would never notice a half-open connection. |
| `buffer` | `1000` | Messages each outlet holds while it is busy. When full, the oldest is dropped and a warning is logged at most once a minute. A waiting `UpstreamConnected` is never dropped. |
| `outlet_timeout` | `5` | Seconds one broadcast or queue push may take. A slower one is left to finish while the outlet holds further messages in its buffer. |

A source that fails validation (unknown driver, empty or unusable url, a `room_resolver` that does not exist, a websocket without `ping_interval` and `idle_timeout`, a malformed key) is disabled with an error in the log that names it. The other sources and the server keep running.

## How the outlets run

The fiber that reads the socket only hands each message to the outlets; it never waits for a broadcast or a queue push, so it always answers the upstream's pings. Each outlet has its own buffer (`buffer`) and its own fiber, which delivers one message at a time with a time-out (`outlet_timeout`). A push that overruns the time-out is left to finish and the outlet waits for it before the next one, so a hanging queue costs one fiber, not one per message. Meanwhile the buffer fills, and once full the oldest message is dropped. A failing or stalled outlet is logged at most once a minute and never affects the other outlet, the connection or other sources.

When the dispatch outlet loses messages, the application hears about it:

- `UpstreamConnected` is never dropped from the buffer, and at most one waits at a time.
- After a message was dropped, or a push failed, the outlet queues one `UpstreamConnected` with reason `recovered`, which is delivered once the outlet moves again. One that is already waiting covers the loss, so a long stall leads to one sync, not one per dropped message.
- After a failed push the outlet waits `outlet_timeout` seconds before it tries that `UpstreamConnected`, unless another push succeeds first. A queue that refuses every push is therefore tried once per time-out, not in a tight loop.

The heartbeat follows the main outlet: dispatch when it is on, otherwise publish. See [Falling back on polling](#falling-back-on-polling).

## The publish outlet

Each message is broadcast from the server process on the configured channel:

```json
{"source": "prices", "event": "price", "payload": {"symbol": "ACME", "price": 12.5}, "arguments": [{"symbol": "ACME", "price": 12.5}], "received_at": "2026-11-23T14:06:17.402+01:00"}
```

The Resonate app is resolved once when the source starts. If `publish.app` is null and the server has several apps, or the id is unknown, the publish outlet of that source stays off and an error is logged.

Use a `private-` channel. Nobody can subscribe to it until `routes/channels.php` authorizes it, so the channel stays closed until a client needs it:

```php
Broadcast::channel('upstream.prices', fn (User $user): bool => $user->can('view-prices'));
```

## The dispatch outlet

The plugin queues a `DispatchUpstreamMessage` job on the configured connection and queue. In the worker, that job fires `UpstreamMessageReceived`:

| Property | Type | Content |
|----------|------|---------|
| `source` | `string` | The source name. |
| `event` | `string` | The Socket.IO event name, or `message` for a plain websocket. |
| `payload` | `mixed` | See [Payloads](#payloads). |
| `arguments` | `list<mixed>` | The arguments exactly as they arrived. See [Payloads](#payloads). |
| `receivedAt` | `CarbonImmutable` | When the Resonate server read the message. |

```php
use Webpatser\ResonateUpstream\Events\UpstreamMessageReceived;

final class UpdatePrice
{
    public function handle(UpstreamMessageReceived $message): void
    {
        if ($message->source !== 'prices' || ! is_array($message->payload)) {
            return;
        }

        Price::query()->updateOrCreate(
            ['symbol' => $message->payload['symbol']],
            ['price' => $message->payload['price'], 'seen_at' => $message->receivedAt],
        );
    }
}
```

### Doing a full sync after a reconnect or lost messages

`UpstreamConnected` takes the same route after every successful connect and reconnect, and after the dispatch outlet lost messages while the connection stayed up. Anything the upstream sent while the connection was down, or that the outlet lost, is gone, so this is where you fetch the current state:

| Property | Type | Content |
|----------|------|---------|
| `source` | `string` | The source name. |
| `connectedAt` | `CarbonImmutable` | When the Resonate server completed the connect; for `recovered`, when it queued the event. |
| `reason` | `string` | `UpstreamConnected::CONNECTED` (`connected`) after a (re)connect, `UpstreamConnected::RECOVERED` (`recovered`) after lost messages. `isRecovery()` tells the second apart. |

```php
use Webpatser\ResonateUpstream\Events\UpstreamConnected;

final class ResyncPrices
{
    public function handle(UpstreamConnected $connected): void
    {
        if ($connected->source === 'prices') {
            SyncAllPrices::dispatch();
        }
    }
}
```

### Queue connections that are refused

When a source starts, the plugin resolves its queue connection (`queue.connection`, else `queue.default`). If that connection uses the `sync`, `deferred` or `background` driver, or is a `failover` connection that (directly or through another `failover`) falls back on one of them or on a connection that is not configured, the dispatch outlet of that source stays off and an error is logged; the publish outlet keeps working. `sync` would run your listeners inside the Resonate server, `deferred` waits for an HTTP response that never comes there, and `background` starts processes from it.

The push itself happens inside the Resonate process, so the queue driver must not block: Redis with the Fledge client and [Torque](https://github.com/webpatser/torque) are fiber-safe. A `database` queue is only safe with a fiber-safe database driver.

## Payloads

| Driver | `event` | `arguments` | `payload` |
|--------|---------|-------------|-----------|
| `socketio` | The event name | Every argument after the event name, decoded, in order. | The only argument when there is exactly one; otherwise the same list as `arguments` (empty for none). |
| `websocket` | `message` | `[$payload]` | The frame decoded as JSON; a frame that is not JSON becomes `['raw' => $frame]`. |

`payload` is a convenience and loses information: `42["e",[1,2]]` and `42["e",1,2]` both have payload `[1,2]`, and `42["e",[]]` and `42["e"]` both have payload `[]`. Read `arguments` when the difference matters; it is `[[1,2]]`, `[1,2]`, `[[]]` and `[]` respectively.

## Falling back on polling

The owning process renews its heartbeat every `ownership.interval` seconds and marks it connected only while the connection is up and the main outlet (dispatch, else publish) delivers; a disconnect is recorded at once. A Socket.IO connection that goes silent is noticed by the client's watchdog after `pingInterval + pingTimeout` (typically 45 seconds), a plain websocket one by `ping_interval` or `idle_timeout`. A process that dies leaves the heartbeat to expire after `heartbeat.ttl` seconds.

The main outlet counts as not delivering, and `alive()` returns false from the next check on, when:

- one push has been running for twice `outlet_timeout` (10 seconds with the defaults). A single push that is slower than `outlet_timeout` but finishes within twice that time does not count, so one slow push does not make the heartbeat flap.
- the latest push failed. The outlet tries again within `outlet_timeout` seconds (see [How the outlets run](#how-the-outlets-run)), so after a single failure the heartbeat is back once the queue accepts a push.
- it dropped a message since the previous check.

```php
use Webpatser\ResonateUpstream\UpstreamStatus;

$interval = UpstreamStatus::alive('prices') ? 60 : 5;
```

`alive()` returns false when the cache cannot be read, so a broken cache means polling, not silence. `app(UpstreamStatus::class)->lastBeat('prices')` returns the time of the last renewal.

The heartbeat carries the clock of the Resonate host and `alive()` compares it with the clock of the host that calls it, so keep both in sync with NTP. A caller whose clock runs more than `heartbeat.ttl` seconds ahead always gets false; one whose clock runs behind is still bounded by the cache entry, which expires after `heartbeat.ttl` seconds.

## Dynamic rooms

For rooms that change while the server runs, implement `RoomResolver` and name the class in `room_resolver`:

```php
use Webpatser\ResonateUpstream\Contracts\RoomResolver;

final class ActiveMarkets implements RoomResolver
{
    public function rooms(string $source): array
    {
        return Cache::get("markets:open:{$source}", []);
    }
}
```

The plugin passes the source name, so one class can serve several sources. It asks the resolver when the source connects and every `rooms.interval` seconds, adds its rooms to the fixed `rooms`, and leaves and joins the difference. A resolver that throws is logged and the current rooms stay.

The resolver runs inside the Resonate server: it must be fiber-safe and quick. Read a fiber-safe cache key that another process (a scheduled command, a worker) keeps up to date. Never query a database or call a slow HTTP API from it.

## Reloads

Resonate has no shutdown hook for plugins, and during `resonate:reload` the old process keeps serving until its drain ends (up to `drain_timeout`) while every tick is cancelled. The plugin therefore does not use ticks for ownership or the heartbeat:

1. Each source has one owner record in the cache with a lease. Processes are ranked by their boot time in microseconds (a random token breaks a tie), so the order never depends on what the cache still holds.
2. A process may hold a source unless a process that outranks it holds a fresh lease. A new process therefore claims at once and connects; the owner renews its lease at every check.
3. About every `ownership.interval` seconds each process checks the record. An older process that finds a newer one's fresh lease keeps its connection while that record says not connected, and leaves the record alone. Once the record says connected, the older process stops sending messages on, closes its connection (up to 3 seconds for the close handshake) and waits.
4. A process takes the source back once the newer one's lease is older than `heartbeat.ttl`. An older process that never closed simply renews its own record again; one that waited connects with a new connection. This covers a new process that claimed and then died, or that Resonate killed because it did not come up in time.

What this guarantees on one node:

- **Normal reload:** the new process wins. Both are connected for up to one interval after the new one connected, plus the close period (about 8 seconds with the defaults); when the old process happens to check at the very moment the new one writes, one more interval (about 13 seconds). A message that arrives in that window can reach the outlets twice. While the new process is still connecting, its record says not connected and `alive()` returns false, although the old connection still delivers.
- **New process cannot connect** (a wrong url, a refused upgrade, a broken config): the old process keeps its connection, so the source is never left without one while the old process lives. That still ends with the old process's drain (`drain_timeout`).
- **Cache flushed before or during a reload:** the newest process still wins and one connection is left. A waiting process remembers the newer lease it saw, so a vanished record does not make it reconnect.
- **New process gone after it connected:** the older one connects again within about `heartbeat.ttl` plus one interval (45 seconds with the defaults), as long as it still runs. An older process that was draining stops at the end of its drain (`drain_timeout`, 30 seconds by default), which can come first; then the source has no connection until the next start. Until a process connects again, `alive()` returns false once the lease has expired.
- **Cache unreachable or hanging:** every cache call of a check times out after one interval, and nobody stops or starts on a failed or timed-out read. The current connection stays up; a process that boots during the outage connects anyway, so two connections can overlap until the cache is back, after which the older one closes. A call that hangs is not repeated while it hangs, so it costs one fiber per source. `alive()` returns false while it cannot read the cache.

`boot()` itself awaits nothing: Resonate calls it before the event loop starts, so the claim and the connect happen in the source's own fiber.

## Logging

The plugin writes through Laravel's logger from inside the Resonate process: to the channel named in `log_channel`, or to the default channel (`LOG_CHANNEL`, with the usual `stack` and `single` setup `storage/logs/laravel.log`) when that is null. Resonate's own `--debug` output is separate and goes to the console. Every line starts with `resonate-upstream [source]:`.

There is one `info` line per source for each of these events, never one per message:

| Event | Line |
|-------|------|
| Source started | `started with the socketio driver; publishing to [channel] and queueing on [connection] queue [name].` |
| This process takes the source | `this process holds the source; connecting.` |
| First connection | `connected.` |
| Every later connection | `connected again (connection N).` |
| A newer process claimed but is not connected yet | `a newer Resonate process claimed the source; keeping this connection until that one is connected.` |
| Handover to a newer process | `a newer Resonate process holds the source and is connected; closing this connection. ...` |
| Taking the source back | `the newer Resonate process stopped renewing its lease; this process connects again.` |
| Stopped | `stopped.` |

The drivers add an `info` line per disconnect with its reason. Warnings and errors cover failures (a refused upgrade, a stalled or failing outlet, a failed ownership check), each logged at most once a minute. With `LOG_LEVEL` above `info`, only those remain.

## Debugging a source

```bash
php artisan resonate-upstream:listen prices --dump
```

Runs the configured driver outside Resonate and prints each message as one line of JSON (`time`, `source`, `event`, `payload`, `arguments`); without `--dump` the lines are shorter and meant for reading. Status lines go to stderr. The command writes nothing to the cache or the queue, publishes nothing, does not ask the room resolver and stops on SIGINT or SIGTERM.

| Option | Purpose |
|--------|---------|
| `--rooms=a,b` | Socket.IO rooms to join on top of the configured ones. |
| `--duration=60` | Stop after this many seconds. |

Mind that it opens a second connection next to the one the server holds.

## Warnings

- **Never run listeners in the server process.** Do not fire your own events synchronously from a plugin or a room resolver: listeners would block the websocket server. The dispatch outlet exists so they run in a worker.
- **A `private-` channel without an authorization callback is closed.** That is the safe default; add the callback in `routes/channels.php` once a client needs the channel.
- **Refused queue drivers:** `sync`, `deferred` and `background` switch the dispatch outlet off (see above).
- **Fiber-safe cache.** Ownership and heartbeat are read and written from the server process; use a store that suspends instead of blocking there.
- **Synchronized clocks.** `alive()` compares the Resonate host's clock with the caller's; run NTP on both (see [Falling back on polling](#falling-back-on-polling)).
- **Duplicates around a reload, gaps after a full buffer.** See [Reloads](#reloads) and [How the outlets run](#how-the-outlets-run).

## Public API

Covered by semantic versioning: `UpstreamPlugin` as a Resonate plugin, `UpstreamServiceProvider`, the config file, `Events\UpstreamMessageReceived`, `Events\UpstreamConnected`, `UpstreamStatus` (`alive()`, `isAlive()`, `lastBeat()`, `fake()`, `set()`), `Contracts\RoomResolver`, `Contracts\ConnectorFactory` with `Transport\ConnectionSpec`, the `resonate-upstream:listen` command, and the fakes in `Testing` with the types they use (`Contracts\Transport`, `Contracts\TransportConnector`, `Transport\ConnectFailed` and the other transport exceptions). Everything marked `@internal` may change in any release.

## Not in v0.1

- Replay of missed messages (see [resonate-delivery](https://github.com/webpatser/resonate-delivery) for replay towards clients).
- Coordination across several Resonate nodes.
- Protocols other than Socket.IO v4 over websocket and plain websocket text frames.

## Testing your integration

### Faking the heartbeat

`UpstreamStatus::fake()` swaps the heartbeat in the container for fixed answers, so code that calls `UpstreamStatus::alive()` can be tested without the cache or the plugin. A source that is not listed is not alive; `set()` changes an answer later:

```php
use Webpatser\ResonateUpstream\UpstreamStatus;

$status = UpstreamStatus::fake(['prices' => true]);

// ... assert the application does not poll ...

$status->set('prices', false);

// ... assert it polls again ...
```

`lastBeat()` of a faked heartbeat returns the current time for a live source and null otherwise.

### Running the plugin without a network

`Webpatser\ResonateUpstream\Testing` holds the fakes this package tests itself with: `FakeTransport` (scripted frames, time-outs and drops), `FakeConnector` and `FakeConnectorFactory`. Bind the factory to `Contracts\ConnectorFactory` to run the plugin or the listen command without a network:

```php
use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeConnectorFactory;
use Webpatser\ResonateUpstream\Testing\FakeTransport;

$transport = FakeTransport::withHandshake()->push('42["price",{"symbol":"ACME","price":12.5}]');

$this->app->instance(ConnectorFactory::class, new FakeConnectorFactory([
    'prices' => new FakeConnector($transport),
]));
```

`FakeConnectorFactory::requested()` lists the `Transport\ConnectionSpec` of every connector it handed out. Your listeners can be tested on their own by constructing `UpstreamMessageReceived` and `UpstreamConnected` directly; `new UpstreamConnected('prices', now()->toImmutable(), UpstreamConnected::RECOVERED)` stands for a sync after lost messages.

## Requirements

- PHP 8.6+
- Laravel 13
- Resonate 1.4+

## PHP version policy

This package supports only the latest stable PHP release. When a new PHP version is released, the next release of this package requires it and support for the previous PHP version ends. Currently: PHP 8.6.

## Testing

```bash
composer test
```

The suite uses the fakes above and opens no network connection.

## License

MIT. See [LICENSE](LICENSE).
