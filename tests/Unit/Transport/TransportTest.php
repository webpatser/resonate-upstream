<?php

declare(strict_types=1);

use Fledge\Async\DeferredCancellation;
use Fledge\Async\Http\Client\Request;
use Fledge\Async\Http\Client\Response;
use Fledge\Async\WebSocket\Client\WebsocketConnectException;
use Webpatser\ResonateUpstream\Drivers\FledgeConnectorFactory;
use Webpatser\ResonateUpstream\Source;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;
use Webpatser\ResonateUpstream\Tests\Support\CountingCancellation;
use Webpatser\ResonateUpstream\Tests\Support\ScriptedWebsocketConnector;
use Webpatser\ResonateUpstream\Transport\ConnectFailed;
use Webpatser\ResonateUpstream\Transport\FledgeConnector;
use Webpatser\ResonateUpstream\Transport\ReceiveTimedOut;
use Webpatser\ResonateUpstream\Transport\TransportClosed;

use function Fledge\Async\async;

it('hands out queued frames in order and records what is sent', function (): void {
    $transport = new FakeTransport()->push('a', 'b');
    $transport->send('x');

    expect($transport->receive(1.0))->toBe('a')
        ->and($transport->receive())->toBe('b')
        ->and($transport->sent())->toBe(['x'])
        ->and($transport->receiveTimeouts())->toBe([1.0, null]);
});

it('wakes a waiting receive when a frame is pushed', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport;
        $received = async(fn () => $transport->receive());

        settle();
        $transport->push('late');

        expect($received->await())->toBe('late');
    });
});

it('times out a waiting receive and stays open', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport;

        expect(fn () => $transport->receive(0.01))->toThrow(ReceiveTimedOut::class)
            ->and($transport->isClosed())->toBeFalse();
    });
});

it('simulates a time-out and a peer disconnect from the script', function (): void {
    $transport = new FakeTransport()->timeOut()->push('after')->drop();

    expect(fn () => $transport->receive(45.0))->toThrow(ReceiveTimedOut::class)
        ->and($transport->receive())->toBe('after')
        ->and($transport->receive())->toBeNull()
        ->and($transport->isClosed())->toBeTrue();
});

it('wakes a waiting receive with null on close and refuses to send afterwards', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport;
        $received = async(fn () => $transport->receive());

        settle();
        async($transport->close(...))->await();
        $transport->close();

        expect($received->await())->toBeNull()
            ->and($transport->closeCalls())->toBe(2)
            ->and(fn () => $transport->send('x'))->toThrow(TransportClosed::class);
    });
});

it('scripts connects and fails once the script runs out', function (): void {
    $transport = new FakeTransport;
    $connector = new FakeConnector($transport, new ConnectFailed('refused'));

    expect($connector->connect())->toBe($transport)
        ->and(fn () => $connector->connect())->toThrow(ConnectFailed::class, 'refused')
        ->and(fn () => $connector->connect())->toThrow(ConnectFailed::class, 'No scripted transport left.')
        ->and($connector->attempts())->toBe(3);
});

it('accepts websocket urls with headers without connecting', function (): void {
    expect(new FledgeConnector('wss://socket.example.com/socket.io/?EIO=4&transport=websocket', ['User-Agent' => 'test']))
        ->toBeInstanceOf(FledgeConnector::class);
});

it('rejects urls that are not websocket urls and unusable time-outs', function (string $url, float $timeout, ?int $ping): void {
    new FledgeConnector($url, connectTimeout: $timeout, pingInterval: $ping);
})->with([
    'https' => ['https://example.com', 15.0, null],
    'no scheme' => ['example.com', 15.0, null],
    'zero time-out' => ['wss://example.com', 0.0, null],
    'zero ping interval' => ['wss://example.com', 15.0, 0],
])->throws(InvalidArgumentException::class);

it('leaves no subscription on the long-lived stop signal, also when Fledge keeps the cancellation', function (): void {
    $fledge = new ScriptedWebsocketConnector(static function (): never {
        throw new RuntimeException('no route to host');
    });
    $connector = new FledgeConnector('wss://socket.example.com', connector: $fledge);
    $stop = new CountingCancellation;

    for ($attempt = 0; $attempt < 5; $attempt++) {
        expect(fn () => $connector->connect($stop))->toThrow(ConnectFailed::class, 'no route to host');
    }

    expect($fledge->retained)->toHaveCount(5)
        ->and($stop->subscriptions())->toBe(0);
});

it('cancels a connect that hangs when the stop signal fires', function (): void {
    runLoop(function (): void {
        $fledge = new ScriptedWebsocketConnector;
        $connector = new FledgeConnector('wss://socket.example.com', connectTimeout: 30.0, connector: $fledge);
        $stop = new DeferredCancellation;

        $attempt = async(fn () => $connector->connect($stop->getCancellation()));
        settle();

        expect($attempt->isComplete())->toBeFalse();

        $stop->cancel();

        expect(fn () => $attempt->await())->toThrow(ConnectFailed::class);
    });
});

it('carries the HTTP status of a refused upgrade', function (int $status, bool $refusal): void {
    $fledge = new ScriptedWebsocketConnector(static function () use ($status): never {
        throw new WebsocketConnectException('refused', new Response('1.1', $status, null, [], '', new Request('https://socket.example.com')));
    });
    $connector = new FledgeConnector('wss://socket.example.com', connector: $fledge);

    try {
        $connector->connect();
        $failure = null;
    } catch (ConnectFailed $e) {
        $failure = $e;
    }

    expect($failure?->status)->toBe($status)
        ->and($failure?->isRefusal())->toBe($refusal)
        ->and($failure?->getMessage())->toContain('HTTP '.$status);
})->with([
    'forbidden' => [403, true],
    'not found' => [404, true],
    'unauthorized' => [401, true],
    'request time-out' => [408, false],
    'rate limited' => [429, false],
    'server error' => [503, false],
]);

it('treats a failure without a response as worth retrying', function (): void {
    expect(new ConnectFailed('timed out')->isRefusal())->toBeFalse();
});

it('turns on websocket pings for plain websocket sources only', function (): void {
    $factory = new FledgeConnectorFactory;
    $websocket = $factory->connector(Source::fromConfig('feed', ['driver' => 'websocket', 'url' => 'wss://feed.example.com'])->connectionSpec());
    $custom = $factory->connector(Source::fromConfig('feed', ['driver' => 'websocket', 'url' => 'wss://feed.example.com', 'ping_interval' => 4])->connectionSpec());
    $off = $factory->connector(Source::fromConfig('feed', ['driver' => 'websocket', 'url' => 'wss://feed.example.com', 'ping_interval' => null, 'idle_timeout' => 60])->connectionSpec());
    $socketIo = $factory->connector(Source::fromConfig('feed', ['url' => 'https://stream.example.com'])->connectionSpec());

    expect($websocket)->toBeInstanceOf(FledgeConnector::class)
        ->and($websocket instanceof FledgeConnector ? $websocket->pingInterval() : 0)->toBe(Source::DEFAULT_PING_INTERVAL)
        ->and($custom instanceof FledgeConnector ? $custom->pingInterval() : 0)->toBe(4)
        ->and($off instanceof FledgeConnector ? $off->pingInterval() : 0)->toBeNull()
        ->and($socketIo instanceof FledgeConnector ? $socketIo->pingInterval() : 0)->toBeNull();
});
