<?php

declare(strict_types=1);

return [

    /*
    |--------------------------------------------------------------------------
    | State store
    |--------------------------------------------------------------------------
    |
    | The owner record of every source, which also carries its heartbeat,
    | lives in this cache store; null uses the default store. The Resonate
    | server writes to it, so it must be fiber-safe there (Redis with the
    | Fledge client, for example), and it must be shared with the processes
    | that call UpstreamStatus::alive().
    |
    */

    'cache' => [
        'store' => env('RESONATE_UPSTREAM_CACHE_STORE'),
        'prefix' => env('RESONATE_UPSTREAM_CACHE_PREFIX', 'resonate-upstream'),
    ],

    /*
    |--------------------------------------------------------------------------
    | Log channel
    |--------------------------------------------------------------------------
    |
    | The server plugin logs from the Resonate process through Laravel's
    | logger: one info line per source when it starts, connects, takes the
    | source over, hands it over or stops, and warnings and errors when
    | something fails. Null writes to the default channel (LOG_CHANNEL);
    | name a channel from config/logging.php to keep these lines apart.
    |
    */

    'log_channel' => env('RESONATE_UPSTREAM_LOG_CHANNEL'),

    /*
    |--------------------------------------------------------------------------
    | Intervals
    |--------------------------------------------------------------------------
    |
    | About every `ownership.interval` seconds (spread by 10 percent either
    | way) each process checks the owner record of its sources and the owner
    | renews its lease and heartbeat; an older process closes its connection
    | within this time after a newer one reports itself connected. A lease
    | that is not renewed expires after `heartbeat.ttl` seconds (at least two
    | intervals plus one second); then any live process takes the source
    | over. `rooms.interval` is the time between room resolver refreshes.
    |
    */

    'ownership' => [
        'interval' => 5.0,
    ],

    'heartbeat' => [
        'ttl' => 40,
    ],

    'rooms' => [
        'interval' => 30.0,
    ],

    /*
    |--------------------------------------------------------------------------
    | Upstream sources
    |--------------------------------------------------------------------------
    |
    | Each entry describes one external socket the Resonate server subscribes
    | to, keyed by a source name of your choosing. See the README for every
    | key. No source is defined by default.
    |
    | 'prices' => [
    |     'driver' => 'socketio',                  // or 'websocket'
    |     'url' => 'https://stream.example.com',
    |     'headers' => ['User-Agent' => 'example-app (+https://example.com)'],
    |     'rooms' => ['ticker'],
    |     'room_resolver' => null,
    |     'events' => ['price'],
    |     'publish' => ['channel' => 'private-upstream.prices', 'event' => 'upstream.message'],
    |     'dispatch' => true,
    |     'queue' => ['connection' => null, 'name' => null],
    |     'reconnect' => ['min' => 5, 'max' => 20, 'reset_after' => 30, 'refused' => 600],
    |     'buffer' => 1000,
    |     'outlet_timeout' => 5,
    | ],
    |
    */

    'sources' => [],

];
