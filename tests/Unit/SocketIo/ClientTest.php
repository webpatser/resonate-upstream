<?php

declare(strict_types=1);

use Fledge\Async\Cancellation;
use Webpatser\ResonateUpstream\SocketIo\Client;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;
use Webpatser\ResonateUpstream\Tests\Support\RecordingLogger;
use Webpatser\ResonateUpstream\Transport\ConnectFailed;

use function Fledge\Async\async;
use function Fledge\Async\delay;

const OPEN_FRAME = '0{"sid":"engine","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}';

/**
 * A reconnect sleep that records each requested delay and only yields to the
 * loop, so no test waits for real. $after gets the number of delays so far.
 *
 * @param  list<float>  $delays
 * @param  (Closure(int): void)|null  $after
 * @return Closure(float, Cancellation): void
 */
function recordingSleep(array &$delays, ?Closure $after = null): Closure
{
    return function (float $seconds, Cancellation $cancellation) use (&$delays, $after): void {
        $delays[] = $seconds;

        if ($after !== null) {
            $after(count($delays));
        }

        delay(0);
    };
}

it('completes the handshake and reports the session', function (): void {
    runLoop(function (): void {
        $transport = FakeTransport::withHandshake('sio-1');
        $client = new Client(new FakeConnector($transport));
        $connected = [];
        $client->onConnected(function (string $sid) use (&$connected): void {
            $connected[] = $sid;
        });

        $run = async($client->run(...));
        settle();

        expect($transport->sent())->toBe(['40'])
            ->and($connected)->toBe(['sio-1'])
            ->and($client->isConnected())->toBeTrue()
            ->and($client->isRunning())->toBeTrue()
            ->and($client->sessionId())->toBe('sio-1')
            ->and($transport->receiveTimeouts()[0])->toBe(10.0)
            ->and($transport->receiveTimeouts()[2])->toBe(45.0);

        $client->stop();
        $run->await();

        expect($client->isRunning())->toBeFalse()
            ->and($client->isConnected())->toBeFalse()
            ->and($client->sessionId())->toBeNull()
            ->and($transport->isClosed())->toBeTrue();
    });
});

it('sends the auth payload with the connect packet', function (): void {
    runLoop(function (): void {
        $transport = FakeTransport::withHandshake();
        $client = new Client(new FakeConnector($transport), auth: ['token' => 'secret']);

        $run = async($client->run(...));
        settle();

        expect($transport->sent())->toBe(['40{"token":"secret"}']);

        $client->stop();
        $run->await();
    });
});

it('uses the fallback watchdog when the open packet has no ping settings', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport()->push('0{"sid":"engine"}', '40{"sid":"socket"}');
        $client = new Client(new FakeConnector($transport), fallbackWatchdog: 7.0);

        $run = async($client->run(...));
        settle();

        expect($transport->receiveTimeouts()[2])->toBe(7.0);

        $client->stop();
        $run->await();
    });
});

it('answers pings with pongs, also during the handshake', function (): void {
    runLoop(function (): void {
        $transport = new FakeTransport()->push(
            '0{"sid":"engine","pingInterval":25000,"pingTimeout":20000}',
            '2',
            '40{"sid":"socket"}',
            '2',
        );
        $client = new Client(new FakeConnector($transport));

        $run = async($client->run(...));
        settle();

        $transport->push('2');
        settle();

        expect($transport->sent())->toBe(['40', '3', '3', '3'])
            ->and($client->isConnected())->toBeTrue();

        $client->stop();
        $run->await();
    });
});

it('joins the rooms, applies changes as a diff and rejoins in full after a reconnect', function (): void {
    runLoop(function (): void {
        $first = FakeTransport::withHandshake('one');
        $second = FakeTransport::withHandshake('two');
        $delays = [];
        $client = new Client(new FakeConnector($first, $second), rooms: ['alpha', 'beta'], sleep: recordingSleep($delays));

        $run = async($client->run(...));
        settle();

        expect($first->sent())->toBe(['40', '42["join","alpha"]', '42["join","beta"]'])
            ->and($client->joinedRooms())->toBe(['alpha', 'beta']);

        $client->setRooms(['beta', 'gamma', 'gamma', '']);

        expect(array_slice($first->sent(), 3))->toBe(['42["leave","alpha"]', '42["join","gamma"]'])
            ->and($client->rooms())->toBe(['beta', 'gamma']);

        $client->setRooms(['gamma', 'beta']);

        expect($first->sent())->toHaveCount(5);

        $first->drop();
        settle();

        expect($second->sent())->toBe(['40', '42["join","gamma"]', '42["join","beta"]'])
            ->and($client->joinedRooms())->toBe(['gamma', 'beta'])
            ->and($client->sessionId())->toBe('two')
            ->and($delays)->toBe([5.0]);

        $client->stop();
        $run->await();
    });
});

it('joins rooms set while disconnected after the next handshake', function (): void {
    runLoop(function (): void {
        $transport = FakeTransport::withHandshake();
        $client = new Client(new FakeConnector($transport), joinEvent: 'subscribe', leaveEvent: 'unsubscribe');
        $client->setRooms(['news']);

        $run = async($client->run(...));
        settle();

        $client->setRooms([]);

        expect($transport->sent())->toBe(['40', '42["subscribe","news"]', '42["unsubscribe","news"]']);

        $client->stop();
        $run->await();
    });
});

it('passes events to the message callback', function (): void {
    runLoop(function (): void {
        $transport = FakeTransport::withHandshake()->push(
            '42["event",{"kind":"a"}]',
            '42["other",{"kind":"b"}]',
            '42["event",{"kind":"c"},2]',
        );
        $client = new Client(new FakeConnector($transport));
        $messages = [];
        $client->onMessage(function (string $event, array $arguments) use (&$messages): void {
            $messages[] = [$event, $arguments];
        });

        $run = async($client->run(...));
        settle();

        expect($messages)->toBe([
            ['event', [['kind' => 'a']]],
            ['other', [['kind' => 'b']]],
            ['event', [['kind' => 'c'], 2]],
        ]);

        $client->stop();
        $run->await();
    });
});

it('only passes the configured event names and ignores other namespaces and junk', function (): void {
    runLoop(function (): void {
        $logger = new RecordingLogger;
        $transport = FakeTransport::withHandshake()->push(
            '42["event",{"kind":"a"}]',
            '42["other",{"kind":"b"}]',
            '42/admin,["event",{"kind":"x"}]',
            'garbage',
            '42["event",{"kind":',
            '42["event",{"kind":"c"}]',
        );
        $client = new Client(new FakeConnector($transport), events: ['event'], logger: $logger);
        $messages = [];
        $client->onMessage(function (string $event, array $arguments) use (&$messages): void {
            $messages[] = $arguments[0]['kind'];
        });

        $run = async($client->run(...));
        settle();

        expect($messages)->toBe(['a', 'c'])
            ->and($client->isConnected())->toBeTrue()
            ->and($logger->messages('debug'))->toHaveCount(2);

        $client->stop();
        $run->await();
    });
});

it('survives a callback that throws', function (): void {
    runLoop(function (): void {
        $logger = new RecordingLogger;
        $transport = FakeTransport::withHandshake()->push('42["event",1]', '42["event",2]');
        $client = new Client(new FakeConnector($transport), logger: $logger);
        $seen = [];
        $client->onConnected(function (): void {
            throw new RuntimeException('connected boom');
        });
        $client->onMessage(function (string $event, array $arguments) use (&$seen): void {
            $seen[] = $arguments[0];

            throw new RuntimeException('message boom');
        });

        $run = async($client->run(...));
        settle();

        expect($seen)->toBe([1, 2])
            ->and($client->isConnected())->toBeTrue()
            ->and($logger->messages('error'))->toBe([
                'Socket.IO connected callback failed: connected boom',
                'Socket.IO message callback failed: message boom',
                'Socket.IO message callback failed: message boom',
            ]);

        $client->stop();
        $run->await();
    });
});

it('closes a silent connection after the watchdog and reconnects with a growing backoff', function (): void {
    runLoop(function (): void {
        $logger = new RecordingLogger;
        $transport = FakeTransport::withHandshake()->timeOut();
        $connector = new FakeConnector($transport);
        $delays = [];
        $client = null;
        $client = new Client($connector, logger: $logger, sleep: recordingSleep($delays, function (int $count) use (&$client): void {
            if ($count === 4) {
                $client?->stop();
            }
        }));

        $client->run();

        expect($transport->isClosed())->toBeTrue()
            ->and($transport->closeCalls())->toBeGreaterThanOrEqual(1)
            ->and($transport->receiveTimeouts()[2])->toBe(45.0)
            ->and($connector->attempts())->toBe(4)
            ->and($delays)->toBe([5.0, 10.0, 20.0, 20.0])
            ->and($logger->messages('info'))->toContain('Socket.IO disconnected: nothing received within 45.0 s')
            ->and($client->isRunning())->toBeFalse();
    });
});

it('keeps growing the backoff for a source that closes right after every handshake', function (): void {
    runLoop(function (): void {
        $connector = new FakeConnector(
            new ConnectFailed('refused'),
            FakeTransport::withHandshake('one')->drop(),
            FakeTransport::withHandshake('two')->drop(),
            FakeTransport::withHandshake('three')->push('1'),
            FakeTransport::withHandshake('four')->drop(),
        );
        $delays = [];
        $connected = 0;
        $client = null;
        $client = new Client($connector, reconnectMin: 1.0, reconnectMax: 8.0, sleep: recordingSleep($delays, function (int $count) use (&$client): void {
            if ($count === 5) {
                $client?->stop();
            }
        }));
        $client->onConnected(function () use (&$connected): void {
            $connected++;
        });

        $client->run();

        expect($delays)->toBe([1.0, 2.0, 4.0, 8.0, 8.0])
            ->and($connected)->toBe(4);
    });
});

it('waits the refusal delay after five connections in a row that the server ended at once', function (): void {
    runLoop(function (): void {
        $logger = new RecordingLogger;
        $connector = new FakeConnector(
            FakeTransport::withHandshake('one')->push('41'),
            FakeTransport::withHandshake('two')->drop(),
            new ConnectFailed('refused'),
            FakeTransport::withHandshake('three')->push('41'),
            FakeTransport::withHandshake('four')->drop(),
            FakeTransport::withHandshake('five')->push('41'),
            FakeTransport::withHandshake('six')->drop(),
        );
        $delays = [];
        $connected = 0;
        $client = null;
        $client = new Client($connector, reconnectMin: 1.0, reconnectMax: 8.0, refusedDelay: 600.0, logger: $logger, sleep: recordingSleep($delays, function (int $count) use (&$client): void {
            if ($count === 7) {
                $client?->stop();
            }
        }));
        $client->onConnected(function () use (&$connected): void {
            $connected++;
        });

        $client->run();

        $errors = $logger->messages('error');

        expect($delays)->toBe([1.0, 2.0, 4.0, 8.0, 8.0, 600.0, 8.0])
            ->and($connected)->toBe(6)
            ->and($errors)->toHaveCount(1)
            ->and($errors[0])->toContain('5 times in a row; waiting 600 s');
    });
});

it('starts the backoff over once a connection stayed up long enough', function (): void {
    runLoop(function (): void {
        $lasting = FakeTransport::withHandshake('lasting');
        $connector = new FakeConnector(
            new ConnectFailed('refused'),
            new ConnectFailed('refused'),
            $lasting,
        );
        $delays = [];
        $client = null;
        $client = new Client($connector, reconnectMin: 1.0, reconnectMax: 8.0, resetAfter: 0.02, sleep: recordingSleep($delays, function (int $count) use (&$client): void {
            if ($count === 3) {
                $client?->stop();
            }
        }));

        $run = async($client->run(...));
        settle(0.05);

        expect($delays)->toBe([1.0, 2.0])
            ->and($client->isConnected())->toBeTrue();

        $lasting->drop();
        $run->await();

        expect($delays)->toBe([1.0, 2.0, 1.0]);
    });
});

it('counts a disconnect or connect error from the server as a failed attempt, however long the connection lasted', function (): void {
    runLoop(function (): void {
        $connector = new FakeConnector(
            FakeTransport::withHandshake('one')->drop(),
            FakeTransport::withHandshake('two')->push('41'),
            FakeTransport::withHandshake('three')->push('44{"message":"rate limited"}'),
        );
        $delays = [];
        $client = null;
        $client = new Client($connector, resetAfter: 0.0, sleep: recordingSleep($delays, function (int $count) use (&$client): void {
            if ($count === 3) {
                $client?->stop();
            }
        }));

        $client->run();

        expect($delays)->toBe([5.0, 10.0, 20.0]);
    });
});

it('waits much longer after a refused upgrade and logs one clear line for it', function (): void {
    runLoop(function (): void {
        $logger = new RecordingLogger;
        $connector = new FakeConnector(
            new ConnectFailed('The upstream refused the websocket upgrade with HTTP 403.', 403),
            new ConnectFailed('The upstream refused the websocket upgrade with HTTP 429.', 429),
        );
        $delays = [];
        $client = null;
        $client = new Client($connector, refusedDelay: 900.0, logger: $logger, sleep: recordingSleep($delays, function (int $count) use (&$client): void {
            if ($count === 2) {
                $client?->stop();
            }
        }));

        $client->run();

        expect($delays)->toBe([900.0, 5.0])
            ->and($logger->messages('error'))->toBe([
                'Socket.IO upstream refused the websocket upgrade with HTTP 403; trying again in 900 s. Check the url and the headers.',
            ])
            ->and(implode("\n", $logger->messages('warning')))->toContain('HTTP 429');
    });
});

it('calls the connected callback after every reconnect', function (): void {
    runLoop(function (): void {
        $connector = new FakeConnector(
            FakeTransport::withHandshake('one')->drop(),
            FakeTransport::withHandshake('two')->push('41'),
            FakeTransport::withHandshake('three'),
        );
        $delays = [];
        $client = new Client($connector, sleep: recordingSleep($delays));
        $connected = [];
        $disconnected = [];
        $client->onConnected(function (string $sid) use (&$connected): void {
            $connected[] = $sid;
        });
        $client->onDisconnected(function (string $reason) use (&$disconnected): void {
            $disconnected[] = $reason;
        });

        $run = async($client->run(...));
        settle();

        expect($connected)->toBe(['one', 'two', 'three'])
            ->and($disconnected)->toBe(['connection closed', 'server disconnected the client'])
            ->and($delays)->toBe([5.0, 10.0]);

        $client->stop();
        $run->await();

        expect($disconnected)->toHaveCount(3)
            ->and($disconnected[2])->toBe('stopped');
    });
});

it('treats a failed handshake as a failed attempt', function (array $frames, string $ending, string $logged): void {
    runLoop(function () use ($frames, $ending, $logged): void {
        $transport = new FakeTransport()->push(...$frames);

        match ($ending) {
            'timeout' => $transport->timeOut(),
            'drop' => $transport->drop(),
            default => $transport,
        };

        $logger = new RecordingLogger;
        $delays = [];
        $client = null;
        $client = new Client(new FakeConnector($transport), logger: $logger, sleep: recordingSleep($delays, function (int $count) use (&$client): void {
            if ($count === 2) {
                $client?->stop();
            }
        }));
        $connected = false;
        $client->onConnected(function () use (&$connected): void {
            $connected = true;
        });

        $client->run();

        expect($connected)->toBeFalse()
            ->and($transport->isClosed())->toBeTrue()
            ->and($delays)->toBe([5.0, 10.0])
            ->and(implode("\n", $logger->messages()))->toContain($logged);
    });
})->with([
    'connect error' => [[OPEN_FRAME, '44{"message":"Not authorized"}'], '', 'Socket.IO connect refused: 44{"message":"Not authorized"}'],
    'handshake time-out' => [[OPEN_FRAME], 'timeout', 'Socket.IO disconnected: handshake timed out'],
    'no open packet' => [['40{"sid":"socket"}'], '', 'Socket.IO disconnected: expected an open packet, got 40{"sid":"socket"}'],
    'peer closes during the handshake' => [[OPEN_FRAME], 'drop', 'Socket.IO disconnected: closed during the handshake'],
    'engine close during the handshake' => [[OPEN_FRAME, '1'], '', 'Socket.IO disconnected: closed during the handshake'],
]);

it('stops while blocked in a backoff', function (): void {
    runLoop(function (): void {
        $client = new Client(new FakeConnector, reconnectMin: 30.0, reconnectMax: 60.0);
        $started = hrtime(true);

        $run = async($client->run(...));
        settle(0.05);

        expect($client->isRunning())->toBeTrue();

        async($client->stop(...))->await();
        $run->await();

        expect((hrtime(true) - $started) / 1e9)->toBeLessThan(1.0)
            ->and($client->isRunning())->toBeFalse()
            ->and($client->isStopped())->toBeTrue();
    });
});

it('does nothing when run after stop or while already running', function (): void {
    runLoop(function (): void {
        $connector = new FakeConnector(FakeTransport::withHandshake());
        $client = new Client($connector);

        $run = async($client->run(...));
        settle();

        $client->run();

        expect($connector->attempts())->toBe(1);

        $client->stop();
        $run->await();
        $client->run();

        expect($connector->attempts())->toBe(1);
    });
});

it('rejects unusable constructor arguments', function (array $arguments): void {
    new Client(new FakeConnector, ...$arguments);
})->with([
    'zero minimum delay' => [['reconnectMin' => 0.0]],
    'negative reset time' => [['resetAfter' => -1.0]],
    'zero refusal delay' => [['refusedDelay' => 0.0]],
    'maximum below minimum' => [['reconnectMin' => 10.0, 'reconnectMax' => 5.0]],
    'zero handshake time-out' => [['handshakeTimeout' => 0.0]],
    'negative watchdog' => [['fallbackWatchdog' => -1.0]],
    'empty join event' => [['joinEvent' => '']],
    'empty room' => [['rooms' => ['news', '']]],
    'empty event name' => [['events' => ['']]],
])->throws(InvalidArgumentException::class);
