<?php

declare(strict_types=1);

use Webpatser\ResonateUpstream\Drivers\SocketIoDriver;
use Webpatser\ResonateUpstream\SocketIo\Client;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;

use function Fledge\Async\async;

it('passes the only argument as payload, and a list otherwise', function (): void {
    runLoop(function (): void {
        $transport = FakeTransport::withHandshake()->push(
            '42["one",{"id":1}]',
            '42["none"]',
            '42["many",1,"b"]',
        );
        $driver = new SocketIoDriver(new Client(new FakeConnector($transport), rooms: ['lobby']));
        $messages = [];
        $connected = 0;
        $driver->onMessage(function (string $event, mixed $payload, array $arguments) use (&$messages): void {
            $messages[] = [$event, $payload, $arguments];
        });
        $driver->onConnected(function () use (&$connected): void {
            $connected++;
        });

        $run = async($driver->run(...));
        settle();

        expect($messages)->toBe([
            ['one', ['id' => 1], [['id' => 1]]],
            ['none', [], []],
            ['many', [1, 'b'], [1, 'b']],
        ])
            ->and($connected)->toBe(1)
            ->and($driver->isConnected())->toBeTrue();

        $driver->setRooms(['lobby', 'extra']);

        expect($transport->sent())->toBe(['40', '42["join","lobby"]', '42["join","extra"]']);

        $driver->stop();
        $run->await();

        expect($driver->isStopped())->toBeTrue();
    });
});
