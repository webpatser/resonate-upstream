<?php

declare(strict_types=1);

use Webpatser\ResonateUpstream\Drivers\DriverType;
use Webpatser\ResonateUpstream\Exceptions\InvalidSource;
use Webpatser\ResonateUpstream\Source;
use Webpatser\ResonateUpstream\Tests\Support\MutableRooms;

it('reads a full Socket.IO source', function (): void {
    $source = Source::fromConfig('prices', [
        'driver' => 'socketio',
        'url' => 'https://stream.example.com',
        'headers' => ['User-Agent' => 'example', 'X-Tags' => ['a', 'b']],
        'rooms' => ['ticker', 'ticker'],
        'room_resolver' => MutableRooms::class,
        'events' => ['price'],
        'publish' => ['channel' => 'private-upstream.prices', 'event' => 'price.changed', 'app' => 'app-id'],
        'dispatch' => false,
        'queue' => ['connection' => 'redis', 'name' => 'upstream'],
        'reconnect' => ['min' => 1, 'max' => 2],
        'connect_timeout' => 3,
    ]);

    expect($source->name)->toBe('prices')
        ->and($source->driver)->toBe(DriverType::SocketIo)
        ->and($source->endpoint)->toBe('wss://stream.example.com/socket.io/?EIO=4&transport=websocket')
        ->and($source->headers)->toBe(['User-Agent' => 'example', 'X-Tags' => ['a', 'b']])
        ->and($source->rooms)->toBe(['ticker'])
        ->and($source->roomResolver)->toBe(MutableRooms::class)
        ->and($source->events)->toBe(['price'])
        ->and($source->publish?->channel)->toBe('private-upstream.prices')
        ->and($source->publish?->event)->toBe('price.changed')
        ->and($source->publish?->app)->toBe('app-id')
        ->and($source->dispatch)->toBeFalse()
        ->and($source->queueConnection)->toBe('redis')
        ->and($source->queueName)->toBe('upstream')
        ->and($source->reconnectMin)->toBe(1.0)
        ->and($source->reconnectMax)->toBe(2.0)
        ->and($source->connectTimeout)->toBe(3.0);
});

it('applies the defaults', function (): void {
    $source = Source::fromConfig('feed', ['url' => 'https://stream.example.com']);

    expect($source->driver)->toBe(DriverType::SocketIo)
        ->and($source->publish)->toBeNull()
        ->and($source->dispatch)->toBeTrue()
        ->and($source->queueConnection)->toBeNull()
        ->and($source->queueName)->toBeNull()
        ->and($source->reconnectMin)->toBe(5.0)
        ->and($source->reconnectMax)->toBe(20.0)
        ->and($source->resetAfter)->toBe(30.0)
        ->and($source->refusedDelay)->toBe(600.0)
        ->and($source->idleTimeout)->toBeNull()
        ->and($source->pingInterval)->toBe(10)
        ->and($source->buffer)->toBe(1000)
        ->and($source->outletTimeout)->toBe(5.0);
});

it('reads the reconnect, ping and outlet settings', function (): void {
    $source = Source::fromConfig('feed', [
        'driver' => 'websocket',
        'url' => 'wss://feed.example.com',
        'reconnect' => ['min' => 2, 'max' => 4, 'reset_after' => 0, 'refused' => 900],
        'ping_interval' => 2.5,
        'buffer' => 50,
        'outlet_timeout' => 1,
    ]);

    expect($source->resetAfter)->toBe(0.0)
        ->and($source->refusedDelay)->toBe(900.0)
        ->and($source->pingInterval)->toBe(3)
        ->and($source->buffer)->toBe(50)
        ->and($source->outletTimeout)->toBe(1.0)
        ->and(Source::fromConfig('feed', ['url' => 'wss://x', 'driver' => 'websocket', 'ping_interval' => null, 'idle_timeout' => 60])->pingInterval)->toBeNull();
});

it('refuses a websocket source that would never notice a half-open connection', function (): void {
    expect(fn () => Source::fromConfig('feed', ['url' => 'wss://x', 'driver' => 'websocket', 'ping_interval' => null]))
        ->toThrow(InvalidSource::class, 'a websocket source needs ping_interval or idle_timeout');

    expect(Source::fromConfig('feed', ['url' => 'https://x', 'ping_interval' => null])->pingInterval)->toBeNull();
});

it('builds the connection spec from public types, with websocket pings for plain websockets only', function (): void {
    $websocket = Source::fromConfig('feed', [
        'driver' => 'websocket',
        'url' => 'wss://feed.example.com/stream',
        'headers' => ['User-Agent' => 'tests'],
        'connect_timeout' => 4,
        'ping_interval' => 7,
    ])->connectionSpec();
    $socketIo = Source::fromConfig('prices', ['url' => 'https://stream.example.com', 'ping_interval' => 7])->connectionSpec();

    expect($websocket->source)->toBe('feed')
        ->and($websocket->url)->toBe('wss://feed.example.com/stream')
        ->and($websocket->headers)->toBe(['User-Agent' => 'tests'])
        ->and($websocket->connectTimeout)->toBe(4.0)
        ->and($websocket->pingInterval)->toBe(7)
        ->and($socketIo->source)->toBe('prices')
        ->and($socketIo->url)->toStartWith('wss://stream.example.com/socket.io/')
        ->and($socketIo->pingInterval)->toBeNull();
});

it('keeps a plain websocket url as it is', function (): void {
    $source = Source::fromConfig('feed', [
        'driver' => 'websocket',
        'url' => 'wss://feed.example.com/stream?token=x',
        'publish' => ['channel' => 'private-feed'],
        'idle_timeout' => 60,
    ]);

    expect($source->driver)->toBe(DriverType::Websocket)
        ->and($source->endpoint)->toBe('wss://feed.example.com/stream?token=x')
        ->and($source->publish?->event)->toBe('upstream.message')
        ->and($source->idleTimeout)->toBe(60.0);
});

it('rejects an unusable source with a clear reason', function (mixed $config, string $reason): void {
    expect(fn () => Source::fromConfig('feed', $config))->toThrow(InvalidSource::class, $reason);
})->with([
    'not an array' => ['https://x', 'the source must be an array'],
    'unknown driver' => [['driver' => 'mqtt', 'url' => 'https://x'], 'unknown driver [mqtt]'],
    'no url' => [['driver' => 'socketio'], 'the url is empty'],
    'blank url' => [['url' => '  '], 'the url is empty'],
    'http url for websocket' => [['driver' => 'websocket', 'url' => 'https://x'], 'must use ws:// or wss://'],
    'ftp url for socketio' => [['url' => 'ftp://x'], 'must use http(s) or ws(s)'],
    'missing resolver' => [['url' => 'https://x', 'room_resolver' => 'App\\Nope'], 'room_resolver [App\\Nope] is not an existing class'],
    'resolver of wrong type' => [['url' => 'https://x', 'room_resolver' => stdClass::class], 'does not implement'],
    'empty room' => [['url' => 'https://x', 'rooms' => ['']], 'every entry in rooms'],
    'publish without channel' => [['url' => 'https://x', 'publish' => ['event' => 'x']], 'publish.channel'],
    'dispatch not a bool' => [['url' => 'https://x', 'dispatch' => 'yes'], 'dispatch must be true or false'],
    'reconnect inverted' => [['url' => 'https://x', 'reconnect' => ['min' => 10, 'max' => 5]], 'reconnect.max must not be below'],
    'zero reconnect' => [['url' => 'https://x', 'reconnect' => ['min' => 0]], 'reconnect.min must be a positive'],
    'bad header' => [['url' => 'https://x', 'headers' => ['X' => 1]], 'header [X]'],
    'negative reset time' => [['url' => 'https://x', 'reconnect' => ['reset_after' => -1]], 'reconnect.reset_after'],
    'zero refusal delay' => [['url' => 'https://x', 'reconnect' => ['refused' => 0]], 'reconnect.refused must be a positive'],
    'zero ping interval' => [['url' => 'https://x', 'ping_interval' => 0], 'ping_interval must be a positive'],
    'zero buffer' => [['url' => 'https://x', 'buffer' => 0], 'buffer must be a positive whole number'],
    'fractional buffer' => [['url' => 'https://x', 'buffer' => 2.5], 'buffer must be a positive whole number'],
    'zero outlet time-out' => [['url' => 'https://x', 'outlet_timeout' => 0], 'outlet_timeout must be a positive'],
]);

it('names the source in the message', function (): void {
    expect(fn () => Source::fromConfig('feed', ['driver' => 'mqtt', 'url' => 'https://x']))
        ->toThrow(InvalidSource::class, 'Upstream source [feed] is invalid');
});
