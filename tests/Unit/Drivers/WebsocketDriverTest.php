<?php

declare(strict_types=1);

use Fledge\Async\Cancellation;
use Webpatser\ResonateUpstream\Drivers\WebsocketDriver;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;
use Webpatser\ResonateUpstream\Tests\Support\RecordingLogger;
use Webpatser\ResonateUpstream\Transport\ConnectFailed;

use function Fledge\Async\async;
use function Fledge\Async\delay;

/**
 * @param  list<float>  $delays
 * @return Closure(float, Cancellation): void
 */
function websocketSleep(array &$delays): Closure
{
    return function (float $seconds, Cancellation $cancellation) use (&$delays): void {
        $delays[] = $seconds;
        delay(0);
    };
}

it('decodes JSON frames and wraps anything else', function (): void {
    expect(WebsocketDriver::payload('{"a":1}'))->toBe(['a' => 1])
        ->and(WebsocketDriver::payload('[1,2]'))->toBe([1, 2])
        ->and(WebsocketDriver::payload('42'))->toBe(42)
        ->and(WebsocketDriver::payload('hello'))->toBe(['raw' => 'hello'])
        ->and(WebsocketDriver::payload('{broken'))->toBe(['raw' => '{broken']);
});

it('passes every frame on as a message and reports the connection', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport()->push('{"a":1}', 'text');
        $driver = new WebsocketDriver(new FakeConnector($transport));
        $messages = [];
        $connected = 0;
        $driver->onMessage(function (string $event, mixed $payload) use (&$messages): void {
            $messages[] = [$event, $payload];
        });
        $driver->onConnected(function () use (&$connected): void {
            $connected++;
        });

        $run = async($driver->run(...));
        settle();

        expect($messages)->toBe([['message', ['a' => 1]], ['message', ['raw' => 'text']]])
            ->and($connected)->toBe(1)
            ->and($driver->isConnected())->toBeTrue()
            ->and($transport->receiveTimeouts()[0])->toBeNull();

        $driver->stop();
        $run->await();

        expect($driver->isStopped())->toBeTrue()
            ->and($driver->isConnected())->toBeFalse()
            ->and($transport->isClosed())->toBeTrue();
    });
});

it('reconnects with a growing backoff that a short-lived connection does not reset', function (): void {
    runLoop(function (): void {
        $delays = [];
        $first = new FakeTransport;
        $second = new FakeTransport;
        $connector = new FakeConnector(new ConnectFailed('down'), $first, new ConnectFailed('down'), new ConnectFailed('down'), $second);
        $driver = new WebsocketDriver($connector, 1.0, 4.0, sleep: websocketSleep($delays));
        $reasons = [];
        $connected = 0;
        $driver->onConnected(function () use (&$connected): void {
            $connected++;
        });
        $driver->onDisconnected(function (string $reason) use (&$reasons): void {
            $reasons[] = $reason;
        });

        $run = async($driver->run(...));
        settle();

        $first->drop();
        settle();

        expect($connector->attempts())->toBe(5)
            ->and($delays)->toBe([1.0, 2.0, 4.0, 4.0])
            ->and($connected)->toBe(2)
            ->and($reasons)->toBe(['connection closed'])
            ->and($driver->isConnected())->toBeTrue();

        $driver->stop();
        $run->await();
    });
});

it('starts the backoff over after a lasting connection', function (): void {
    runLoop(function (): void {
        $delays = [];
        $lasting = new FakeTransport;
        $connector = new FakeConnector(new ConnectFailed('down'), new ConnectFailed('down'), $lasting, new FakeTransport);
        $driver = new WebsocketDriver($connector, 1.0, 8.0, sleep: websocketSleep($delays), resetAfter: 0.02);

        $run = async($driver->run(...));
        settle(0.05);

        $lasting->drop();
        settle();

        expect($delays)->toBe([1.0, 2.0, 1.0])
            ->and($driver->isConnected())->toBeTrue();

        $driver->stop();
        $run->await();
    });
});

it('waits the refusal delay after a refused upgrade', function (): void {
    runLoop(function (): void {
        $delays = [];
        $logger = new RecordingLogger;
        $connector = new FakeConnector(new ConnectFailed('refused', 401), new FakeTransport);
        $driver = new WebsocketDriver($connector, logger: $logger, sleep: websocketSleep($delays), refusedDelay: 120.0);

        $run = async($driver->run(...));
        settle();

        expect($delays)->toBe([120.0])
            ->and($logger->messages('error'))->toBe(['Websocket upstream refused the upgrade with HTTP 401; trying again in 120 s. Check the url and the headers.'])
            ->and($driver->isConnected())->toBeTrue();

        $driver->stop();
        $run->await();
    });
});

it('passes the payload as the only argument', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport()->push('[1,2]');
        $driver = new WebsocketDriver(new FakeConnector($transport));
        $messages = [];
        $driver->onMessage(function (string $event, mixed $payload, array $arguments) use (&$messages): void {
            $messages[] = [$event, $payload, $arguments];
        });

        $run = async($driver->run(...));
        settle();

        expect($messages)->toBe([['message', [1, 2], [[1, 2]]]]);

        $driver->stop();
        $run->await();
    });
});

it('closes and reconnects after the idle time-out', function (): void {
    runLoop(function (): void {
        $delays = [];
        $first = new FakeTransport()->timeOut();
        $second = new FakeTransport;
        $driver = new WebsocketDriver(new FakeConnector($first, $second), idleTimeout: 30.0, sleep: websocketSleep($delays));
        $reasons = [];
        $driver->onDisconnected(function (string $reason) use (&$reasons): void {
            $reasons[] = $reason;
        });

        $run = async($driver->run(...));
        settle();

        expect($first->isClosed())->toBeTrue()
            ->and($first->receiveTimeouts())->toBe([30.0])
            ->and($reasons)->toBe(['nothing received within 30.0 s'])
            ->and($driver->isConnected())->toBeTrue();

        $driver->stop();
        $run->await();
    });
});

it('stops for good, also during the backoff', function (): void {
    runLoop(function (): void {
        $driver = new WebsocketDriver(new FakeConnector, 0.5, 0.5);

        $run = async($driver->run(...));
        settle();

        $driver->stop();
        $run->await();
        $driver->run();

        expect($driver->isStopped())->toBeTrue();
    }, 2.0);
});

it('keeps reading when a callback throws', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport()->push('1', '2');
        $driver = new WebsocketDriver(new FakeConnector($transport));
        $seen = [];
        $driver->onMessage(function (string $event, mixed $payload) use (&$seen): void {
            $seen[] = $payload;

            throw new RuntimeException('listener broke');
        });

        $run = async($driver->run(...));
        settle();

        expect($seen)->toBe([1, 2]);

        $driver->stop();
        $run->await();
    });
});

it('rejects a non-positive idle time-out', function (): void {
    expect(fn () => new WebsocketDriver(new FakeConnector, idleTimeout: 0.0))->toThrow(InvalidArgumentException::class);
});
