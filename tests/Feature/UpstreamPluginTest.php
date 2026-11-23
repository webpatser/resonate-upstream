<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Queue;
use Monolog\Handler\NullHandler;
use Webpatser\Resonate\Application;
use Webpatser\ResonateUpstream\Events\UpstreamConnected;
use Webpatser\ResonateUpstream\Events\UpstreamMessageReceived;
use Webpatser\ResonateUpstream\Jobs\DispatchUpstreamMessage;
use Webpatser\ResonateUpstream\State\Ownership;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;
use Webpatser\ResonateUpstream\Tests\Support\CapturingLogChannel;
use Webpatser\ResonateUpstream\Tests\Support\MutableRooms;
use Webpatser\ResonateUpstream\Tests\Support\RecordingLogger;
use Webpatser\ResonateUpstream\Tests\Support\RecordingPluginContext;
use Webpatser\ResonateUpstream\UpstreamPlugin;
use Webpatser\ResonateUpstream\UpstreamStatus;

/**
 * Jobs of the given event class the bus fake recorded.
 *
 * @param  class-string  $event
 * @return list<DispatchUpstreamMessage>
 */
function queuedEvents(string $event): array
{
    return Bus::dispatched(DispatchUpstreamMessage::class, fn (DispatchUpstreamMessage $job): bool => $job->event instanceof $event)
        ->values()
        ->all();
}

it('publishes a message on the channel when only publish is on', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['dispatch' => false])], ['alpha' => new FakeConnector($transport)]);
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    $app = $context->broadcasts[0]['app'] ?? null;

    expect($context->broadcasts)->toHaveCount(1)
        ->and($app)->toBeInstanceOf(Application::class)
        ->and($app instanceof Application ? $app->id() : null)->toBe('test-app')
        ->and($context->broadcasts[0]['channel'])->toBe('private-upstream.alpha')
        ->and($context->broadcasts[0]['event'])->toBe('upstream.message')
        ->and($context->broadcasts[0]['data']['source'])->toBe('alpha')
        ->and($context->broadcasts[0]['data']['event'])->toBe('update')
        ->and($context->broadcasts[0]['data']['payload'])->toBe(['id' => 1])
        ->and($context->broadcasts[0]['data']['arguments'])->toBe([['id' => 1]])
        ->and($context->broadcasts[0]['data']['received_at'])->toBeString();

    Bus::assertNotDispatched(DispatchUpstreamMessage::class);
});

it('queues the message on the configured connection and queue when only dispatch is on', function (): void {
    Queue::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['publish' => null])], ['alpha' => new FakeConnector($transport)]);
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    expect($context->broadcasts)->toBe([]);

    Queue::assertPushedOn('upstream', DispatchUpstreamMessage::class, function (DispatchUpstreamMessage $job): bool {
        return $job->connection === 'redis'
            && $job->event instanceof UpstreamMessageReceived
            && $job->event->source === 'alpha'
            && $job->event->event === 'update'
            && $job->event->payload === ['id' => 1]
            && $job->event->arguments === [['id' => 1]];
    });

    Queue::assertPushed(DispatchUpstreamMessage::class, fn (DispatchUpstreamMessage $job): bool => $job->event instanceof UpstreamConnected);
});

it('keeps the raw arguments next to the payload, so different argument lists stay apart', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['events' => []])], ['alpha' => new FakeConnector($transport)]);
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["e",[1,2]]', '42["e",1,2]', '42["e",[]]', '42["e"]');
        settle();

        stopPlugin($plugin);
    });

    $queued = array_map(
        static fn (DispatchUpstreamMessage $job): array => $job->event instanceof UpstreamMessageReceived ? [$job->event->payload, $job->event->arguments] : [],
        queuedEvents(UpstreamMessageReceived::class),
    );

    $published = array_map(static fn (array $broadcast): array => [$broadcast['data']['payload'], $broadcast['data']['arguments']], $context->broadcasts);

    $expected = [
        [[1, 2], [[1, 2]]],
        [[1, 2], [1, 2]],
        [[], [[]]],
        [[], []],
    ];

    expect($queued)->toBe($expected)
        ->and($published)->toBe($expected);
});

it('sends a message to both outlets when both are on', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector($transport)]);
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]', '42["update",{"id":2}]');
        settle();

        stopPlugin($plugin);
    });

    $messages = queuedEvents(UpstreamMessageReceived::class);

    expect($context->broadcasts)->toHaveCount(2)
        ->and($messages)->toHaveCount(2)
        ->and($messages[1]->event)->toBeInstanceOf(UpstreamMessageReceived::class);

    /** @var UpstreamMessageReceived $second */
    $second = $messages[1]->event;

    expect($second->payload)->toBe(['id' => 2]);
});

it('keeps the connection but sends nothing on when both outlets are off', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['publish' => null, 'dispatch' => false])], ['alpha' => new FakeConnector($transport)]);
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        expect($plugin->driver('alpha')?->isConnected())->toBeTrue();

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    expect($context->broadcasts)->toBe([])
        ->and($transport->sent())->toBe(['40', '42["join","lobby"]']);

    Bus::assertNothingDispatched();
});

it('passes only the configured events on', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['dispatch' => false])], ['alpha' => new FakeConnector($transport)]);
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["other",{"id":1}]', '42["update",{"id":2}]');
        settle();

        stopPlugin($plugin);
    });

    expect($context->broadcasts)->toHaveCount(1)
        ->and($context->broadcasts[0]['data']['payload'])->toBe(['id' => 2]);
});

it('joins and leaves the rooms of the room resolver, which gets the source name', function (): void {
    Bus::fake();
    MutableRooms::$rooms = ['room-1'];
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['room_resolver' => MutableRooms::class])], ['alpha' => new FakeConnector($transport)]);
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $transport): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        expect($transport->sent())->toBe(['40', '42["join","lobby"]', '42["join","room-1"]']);

        MutableRooms::$rooms = ['room-2', 'lobby'];
        $plugin->refreshRooms();

        expect(array_slice($transport->sent(), 3))->toBe(['42["leave","room-1"]', '42["join","room-2"]']);

        $ticks = $plugin->ticks();

        expect($ticks)->toHaveCount(1)
            ->and($ticks[0]['interval'])->toBe(0.05);

        MutableRooms::$rooms = [];
        ($ticks[0]['callback'])();

        expect(array_slice($transport->sent(), 5))->toBe(['42["leave","room-2"]']);

        stopPlugin($plugin);
    });

    expect(MutableRooms::$sources)->not->toBe([])
        ->and(array_unique(MutableRooms::$sources))->toBe(['alpha']);
});

it('registers no tick without a room resolver', function (): void {
    Bus::fake();
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector(FakeTransport::withHandshake())]);
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin): void {
        $plugin->boot(new RecordingPluginContext);

        expect($plugin->ticks())->toBe([]);

        stopPlugin($plugin);
    });
});

it('keeps a source running when its room resolver fails', function (): void {
    Bus::fake();
    MutableRooms::$fail = true;
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['room_resolver' => MutableRooms::class])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $plugin->refreshRooms();
        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    expect($transport->sent())->toBe(['40', '42["join","lobby"]'])
        ->and($context->broadcasts)->toHaveCount(1)
        ->and(implode("\n", $logger->messages('warning')))->toContain('room resolver failed');
});

it('sets the heartbeat while connected and removes it when the connection drops', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector($transport)]);
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $transport): void {
        expect(UpstreamStatus::alive('alpha'))->toBeFalse();

        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue()
            ->and(app(UpstreamStatus::class)->lastBeat('alpha'))->not->toBeNull();

        $transport->drop();
        settle(0.03);

        expect(UpstreamStatus::alive('alpha'))->toBeFalse()
            ->and($plugin->driver('alpha')?->isConnected())->toBeFalse()
            ->and($plugin->owns('alpha'))->toBeTrue();

        stopPlugin($plugin);
    });
});

it('does not touch the cache in boot', function (): void {
    Bus::fake();
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector(FakeTransport::withHandshake())]);
    $plugin = upstreamPlugin();
    $ownership = app(Ownership::class);

    $plugin->boot(new RecordingPluginContext);

    expect($ownership->current('alpha'))->toBeNull()
        ->and(UpstreamStatus::alive('alpha'))->toBeFalse()
        ->and($plugin->driver('alpha')?->isConnected())->toBeFalse();

    runLoop(function () use ($plugin, $ownership): void {
        settle(0.05);

        expect($ownership->current('alpha'))->not->toBeNull()
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        stopPlugin($plugin);
    });

    expect($ownership->current('alpha'))->toBeNull();
});

it('queues UpstreamConnected after every reconnect', function (): void {
    Bus::fake();
    $first = FakeTransport::withHandshake('one');
    $second = FakeTransport::withHandshake('two');
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector($first, $second)]);
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $first): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        $first->drop();
        settle(0.1);

        expect($plugin->driver('alpha')?->isConnected())->toBeTrue();

        stopPlugin($plugin);
    });

    $connected = queuedEvents(UpstreamConnected::class);

    expect($connected)->toHaveCount(2)
        ->and($connected[0]->event->source)->toBe('alpha')
        ->and($connected[0]->connection)->toBe('redis')
        ->and($connected[0]->queue)->toBe('upstream');
});

it('switches the dispatch outlet off for a queue driver that would run in the server', function (string $driver): void {
    Bus::fake();
    config()->set('queue.connections.inline', ['driver' => $driver]);
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['queue' => ['connection' => 'inline', 'name' => null]])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    expect($context->broadcasts)->toHaveCount(1)
        ->and(implode("\n", $logger->messages('error')))->toContain('dispatch outlet disabled')
        ->and(implode("\n", $logger->messages('error')))->toContain('['.$driver.']');

    Bus::assertNothingDispatched();
})->with(['sync', 'deferred', 'background']);

it('refuses a failover queue that falls back on a refused driver', function (array $connections, string $reason): void {
    Bus::fake();
    config()->set('queue.connections', $connections);
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['queue' => ['connection' => 'failover', 'name' => null]])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    $errors = implode("\n", $logger->messages('error'));

    expect($context->broadcasts)->toHaveCount(1)
        ->and($errors)->toContain('dispatch outlet disabled: failover queue connection [failover]')
        ->and($errors)->toContain($reason);

    Bus::assertNothingDispatched();
})->with([
    'the skeleton failover' => [[
        'database' => ['driver' => 'database'],
        'deferred' => ['driver' => 'deferred'],
        'failover' => ['driver' => 'failover', 'connections' => ['database', 'deferred']],
    ], 'queue connection [deferred] uses the [deferred] driver'],
    'a nested failover' => [[
        'redis' => ['driver' => 'redis'],
        'sync' => ['driver' => 'sync'],
        'inner' => ['driver' => 'failover', 'connections' => ['sync']],
        'failover' => ['driver' => 'failover', 'connections' => ['redis', 'inner']],
    ], 'queue connection [sync] uses the [sync] driver'],
    'a cycle' => [[
        'failover' => ['driver' => 'failover', 'connections' => ['loop']],
        'loop' => ['driver' => 'failover', 'connections' => ['failover']],
    ], 'refers to itself'],
    'a missing connection' => [[
        'failover' => ['driver' => 'failover', 'connections' => ['redis', 'gone']],
        'redis' => ['driver' => 'redis'],
    ], 'queue connection [gone] is not configured'],
]);

it('accepts a failover queue whose connections are all real queues', function (): void {
    Bus::fake();
    config()->set('queue.connections', [
        'redis' => ['driver' => 'redis'],
        'backup' => ['driver' => 'redis'],
        'failover' => ['driver' => 'failover', 'connections' => ['redis', 'backup']],
    ]);
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['queue' => ['connection' => 'failover', 'name' => null]])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $transport): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    expect($logger->messages('error'))->toBe([])
        ->and(queuedEvents(UpstreamMessageReceived::class))->toHaveCount(1);
});

it('refuses the default queue connection when it is sync', function (): void {
    Bus::fake();
    config()->set('queue.default', 'sync');
    upstream(['alpha' => sourceConfig(['queue' => ['connection' => null, 'name' => null]])], ['alpha' => new FakeConnector(FakeTransport::withHandshake())]);
    $logger = new RecordingLogger;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        stopPlugin($plugin);
    });

    expect(implode("\n", $logger->messages('error')))->toContain('queue connection [sync]');

    Bus::assertNothingDispatched();
});

it('resolves the publish app once at start and switches the outlet off when it cannot', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $context->severalApps = true;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]', '42["update",{"id":2}]', '42["update",{"id":3}]');
        settle();

        stopPlugin($plugin);
    });

    $errors = $logger->messages('error');

    expect($context->broadcasts)->toBe([])
        ->and($context->applicationLookups)->toBe(1)
        ->and($errors)->toHaveCount(1)
        ->and($errors[0])->toContain('publish outlet disabled')
        ->and($errors[0])->toContain('Set publish.app')
        ->and(queuedEvents(UpstreamMessageReceived::class))->toHaveCount(3);
});

it('disables only an invalid source', function (array $broken, string $reason): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(
        ['broken' => sourceConfig($broken), 'alpha' => sourceConfig(['dispatch' => false])],
        ['alpha' => new FakeConnector($transport)],
    );
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    $errors = implode("\n", $logger->messages('error'));

    expect($plugin->sourceNames())->toBe(['alpha'])
        ->and($context->broadcasts)->toHaveCount(1)
        ->and($errors)->toContain('resonate-upstream [broken]: source disabled')
        ->and($errors)->toContain($reason);
})->with([
    'unknown driver' => [['driver' => 'mqtt'], 'unknown driver [mqtt]'],
    'empty url' => [['url' => ''], 'the url is empty'],
    'missing room resolver' => [['room_resolver' => 'App\\Missing\\Rooms'], 'room_resolver [App\\Missing\\Rooms] is not an existing class'],
]);

it('keeps the other sources running when building a source fails', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(
        ['broken' => sourceConfig(), 'alpha' => sourceConfig(['dispatch' => false])],
        ['broken' => new RuntimeException('connector exploded'), 'alpha' => new FakeConnector($transport)],
    );
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('42["update",{"id":1}]');
        settle();

        stopPlugin($plugin);
    });

    expect($plugin->sourceNames())->toBe(['alpha'])
        ->and($context->broadcasts)->toHaveCount(1)
        ->and(implode("\n", $logger->messages('error')))->toContain('connector exploded');
});

it('isolates a failing outlet from the read loop, the other outlet and other sources, and logs it once', function (): void {
    Bus::fake();
    $alpha = FakeTransport::withHandshake();
    $beta = FakeTransport::withHandshake();
    upstream(
        ['alpha' => sourceConfig(), 'beta' => sourceConfig(['publish' => null])],
        ['alpha' => new FakeConnector($alpha), 'beta' => new FakeConnector($beta)],
    );
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $context->failWith = new RuntimeException('channel manager down');
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $context, $alpha, $beta): void {
        $plugin->boot($context);
        settle(0.05);

        $alpha->push('42["update",{"id":1}]', '42["update",{"id":2}]');
        $beta->push('42["update",{"id":3}]');
        settle();

        expect($plugin->driver('alpha')?->isConnected())->toBeTrue()
            ->and($plugin->driver('beta')?->isConnected())->toBeTrue();

        stopPlugin($plugin);
    });

    $payloads = array_map(
        static fn (DispatchUpstreamMessage $job): mixed => $job->event instanceof UpstreamMessageReceived ? [$job->event->source, $job->event->payload] : null,
        queuedEvents(UpstreamMessageReceived::class),
    );

    $failures = array_values(array_filter($logger->messages('warning'), static fn (string $line): bool => str_contains($line, 'failed: channel manager down')));

    expect($payloads)->toEqualCanonicalizing([['alpha', ['id' => 1]], ['alpha', ['id' => 2]], ['beta', ['id' => 3]]])
        ->and($failures)->toBe(['resonate-upstream [alpha]: publishing to [private-upstream.alpha] failed: channel manager down']);
});

it('logs one info line per source when it starts, takes the source, connects, reconnects and stops', function (): void {
    Bus::fake();
    $first = FakeTransport::withHandshake('one');
    $second = FakeTransport::withHandshake('two');
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector($first, $second)]);
    $logger = new RecordingLogger;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin, $first): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        $first->push('42["update",{"id":1}]', '42["update",{"id":2}]');
        settle();

        $first->drop();
        settle(0.1);

        stopPlugin($plugin);
    });

    $lines = array_values(array_filter(
        $logger->messages('info'),
        static fn (string $line): bool => ! str_starts_with($line, 'resonate-upstream [alpha]: Socket.IO disconnected'),
    ));

    expect($lines)->toBe([
        'resonate-upstream [alpha]: started with the socketio driver; publishing to [private-upstream.alpha] and queueing on [redis] queue [upstream].',
        'resonate-upstream [alpha]: this process holds the source; connecting.',
        'resonate-upstream [alpha]: connected.',
        'resonate-upstream [alpha]: connected again (connection 2).',
        'resonate-upstream [alpha]: stopped.',
    ]);
});

it('names the outlets that are on in the start line', function (): void {
    upstream(['alpha' => sourceConfig(['publish' => null, 'dispatch' => false, 'driver' => 'websocket', 'url' => 'wss://feed.test'])], ['alpha' => new FakeConnector]);
    $logger = new RecordingLogger;
    $plugin = upstreamPlugin($logger);

    runLoop(function () use ($plugin): void {
        $plugin->boot(new RecordingPluginContext);
        stopPlugin($plugin);
    });

    expect($logger->messages('info')[0] ?? null)->toBe('resonate-upstream [alpha]: started with the websocket driver; no outlet is on.');
});

it('logs to the configured log channel, and to the default channel without one', function (?string $channel): void {
    Bus::fake();
    CapturingLogChannel::$handler = null;
    config()->set('logging.channels.capturing', ['driver' => 'custom', 'via' => CapturingLogChannel::class]);
    config()->set('logging.default', $channel === null ? 'capturing' : 'null');
    config()->set('logging.channels.null', ['driver' => 'monolog', 'handler' => NullHandler::class]);
    config()->set('resonate-upstream.log_channel', $channel);
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector(FakeTransport::withHandshake())]);
    $plugin = app()->make(UpstreamPlugin::class, ['rank' => 42]);

    runLoop(function () use ($plugin): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        stopPlugin($plugin);
    });

    expect(implode("\n", CapturingLogChannel::messages()))
        ->toContain('resonate-upstream [alpha]: started with the socketio driver')
        ->toContain('resonate-upstream [alpha]: connected.')
        ->toContain('resonate-upstream [alpha]: stopped.');
})->with([
    'a named channel' => ['capturing'],
    'the default channel' => [null],
]);

it('passes plain websocket frames on as decoded JSON or raw text', function (): void {
    Bus::fake();
    $transport = new FakeTransport;
    upstream(
        ['feed' => sourceConfig(['driver' => 'websocket', 'url' => 'wss://feed.test/stream', 'rooms' => [], 'events' => [], 'publish' => ['channel' => 'private-feed']])],
        ['feed' => new FakeConnector($transport)],
    );
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('{"price":12.5}', 'heartbeat');
        settle();

        stopPlugin($plugin);
    });

    expect(array_map(static fn (array $broadcast): mixed => [$broadcast['event'], $broadcast['data']['event'], $broadcast['data']['payload'], $broadcast['data']['arguments']], $context->broadcasts))
        ->toBe([
            ['upstream.message', 'message', ['price' => 12.5], [['price' => 12.5]]],
            ['upstream.message', 'message', ['raw' => 'heartbeat'], [['raw' => 'heartbeat']]],
        ])
        ->and($transport->sent())->toBe([])
        ->and(queuedEvents(UpstreamConnected::class))->toHaveCount(1);
});
