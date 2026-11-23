<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\Bus;
use Webpatser\ResonateUpstream\Events\UpstreamConnected;
use Webpatser\ResonateUpstream\Events\UpstreamMessageReceived;
use Webpatser\ResonateUpstream\Jobs\DispatchUpstreamMessage;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;
use Webpatser\ResonateUpstream\Tests\Support\HangingBus;
use Webpatser\ResonateUpstream\Tests\Support\RecordingLogger;
use Webpatser\ResonateUpstream\Tests\Support\RecordingPluginContext;
use Webpatser\ResonateUpstream\UpstreamStatus;

/**
 * @param  list<mixed>  $jobs
 * @return list<string>
 */
function jobKinds(array $jobs): array
{
    return array_map(static function (mixed $job): string {
        if (! $job instanceof DispatchUpstreamMessage) {
            return '?';
        }

        return $job->event instanceof UpstreamMessageReceived ? 'message:'.json_encode($job->event->payload) : $job->event->reason;
    }, $jobs);
}

it('keeps answering pings and publishing while the queue hangs', function (): void {
    $bus = new HangingBus;
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['buffer' => 3, 'outlet_timeout' => 0.02])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin($logger, bus: $bus);

    runLoop(function () use ($plugin, $context, $transport, $bus): void {
        $plugin->boot($context);
        settle(0.05);

        $transport->push('2', '42["update",1]', '42["update",2]', '42["update",3]', '42["update",4]', '42["update",5]', '2');
        settle(0.1);

        $pongs = array_values(array_filter($transport->sent(), static fn (string $frame): bool => $frame === '3'));

        expect($pongs)->toHaveCount(2)
            ->and($plugin->driver('alpha')?->isConnected())->toBeTrue()
            ->and(UpstreamStatus::alive('alpha'))->toBeFalse()
            ->and(array_column(array_column($context->broadcasts, 'data'), 'payload'))->toBe([3, 4, 5])
            ->and(jobKinds($bus->started))->toBe(['connected'])
            ->and($bus->finished)->toBe([]);

        $bus->release();
        settle(0.1);

        expect(jobKinds($bus->finished))->toBe(['connected', 'message:3', 'message:4', 'recovered', 'message:5'])
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        stopPlugin($plugin);
    });

    $warnings = $logger->messages('warning');
    $stalled = array_filter($warnings, static fn (string $line): bool => str_contains($line, 'queueing on [redis] did not finish within'));
    $dropped = array_filter($warnings, static fn (string $line): bool => str_contains($line, 'queueing on [redis] is falling behind'));

    expect($stalled)->toHaveCount(1)
        ->and($dropped)->toHaveCount(1)
        ->and(implode("\n", $logger->messages('info')))->toContain('queueing on [redis] is moving again');
});

it('sends UpstreamConnected through the same buffer as the messages, in order', function (): void {
    $bus = new HangingBus;
    $bus->release();
    $transport = FakeTransport::withHandshake()->push('42["update",1]');
    upstream(['alpha' => sourceConfig(['publish' => null])], ['alpha' => new FakeConnector($transport)]);
    $plugin = upstreamPlugin(bus: $bus);

    runLoop(function () use ($plugin): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        stopPlugin($plugin);
    });

    expect(jobKinds($bus->finished))->toBe(['connected', 'message:1']);
});

it('drops what is waiting once a hanging outlet is stopped', function (): void {
    $bus = new HangingBus;
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['publish' => null, 'outlet_timeout' => 0.01])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $plugin = upstreamPlugin($logger, bus: $bus);

    runLoop(function () use ($plugin, $transport): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        $transport->push('42["update",1]', '42["update",2]');
        settle();

        stopPlugin($plugin);

        expect($plugin->finished('alpha'))->toBeTrue();
    });

    expect(implode("\n", $logger->messages('warning')))->toContain('still hangs at shutdown; 2 waiting messages dropped')
        ->and(jobKinds($bus->started))->toBe(['connected']);
});

it('reports the source not alive while the dispatch outlet hangs, and alive again once it moves', function (): void {
    $bus = new HangingBus;
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['publish' => null, 'outlet_timeout' => 0.01])], ['alpha' => new FakeConnector($transport)]);
    $plugin = upstreamPlugin(bus: $bus);

    runLoop(function () use ($plugin, $bus): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.1);

        expect($plugin->driver('alpha')?->isConnected())->toBeTrue()
            ->and(jobKinds($bus->started))->toBe(['connected'])
            ->and(UpstreamStatus::alive('alpha'))->toBeFalse()
            ->and(app(UpstreamStatus::class)->lastBeat('alpha'))->toBeNull();

        $bus->release();
        settle(0.05);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue();

        stopPlugin($plugin);
    });
});

it('does not count one push that is slower than outlet_timeout as hanging', function (): void {
    $bus = new HangingBus;
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['publish' => null, 'outlet_timeout' => 0.1])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $plugin = upstreamPlugin($logger, bus: $bus);

    runLoop(function () use ($plugin, $bus): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.03);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue();

        settle(0.1);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue();

        $bus->release();
        settle(0.03);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue()
            ->and(jobKinds($bus->finished))->toBe(['connected']);

        stopPlugin($plugin);
    });

    expect(implode("\n", $logger->messages('warning')))->toContain('did not finish within 0.1 s');
});

it('judges a source without a dispatch outlet on its publish outlet', function (): void {
    Bus::fake();
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['dispatch' => false])], ['alpha' => new FakeConnector($transport)]);
    $context = new RecordingPluginContext;
    $plugin = upstreamPlugin();

    runLoop(function () use ($plugin, $context, $transport): void {
        $plugin->boot($context);
        settle(0.05);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue();

        $context->failWith = new RuntimeException('channel manager down');
        $transport->push('42["update",1]');
        settle(0.05);

        expect(UpstreamStatus::alive('alpha'))->toBeFalse();

        $context->failWith = null;
        $transport->push('42["update",2]');
        settle(0.05);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue()
            ->and(array_column(array_column($context->broadcasts, 'data'), 'payload'))->toBe([2]);

        stopPlugin($plugin);
    });
});

it('never drops a waiting UpstreamConnected and sends no second one for drops it covers', function (): void {
    $bus = new HangingBus;
    $first = FakeTransport::withHandshake('one');
    $second = FakeTransport::withHandshake('two');
    upstream(['alpha' => sourceConfig(['publish' => null, 'buffer' => 2, 'outlet_timeout' => 0.01])], ['alpha' => new FakeConnector($first, $second)]);
    $plugin = upstreamPlugin(bus: $bus);

    runLoop(function () use ($plugin, $bus, $first, $second): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        $first->drop();
        settle(0.05);

        expect($plugin->driver('alpha')?->isConnected())->toBeTrue();

        $second->push('42["update",1]', '42["update",2]', '42["update",3]');
        settle(0.03);

        $bus->release();
        settle(0.1);

        expect(jobKinds($bus->finished))->toBe(['connected', 'connected', 'message:3']);

        stopPlugin($plugin);
    });
});

it('queues exactly one recovered UpstreamConnected once the outlet moves again after drops', function (): void {
    $bus = new HangingBus;
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['publish' => null, 'buffer' => 2, 'outlet_timeout' => 0.01])], ['alpha' => new FakeConnector($transport)]);
    $plugin = upstreamPlugin(bus: $bus);

    runLoop(function () use ($plugin, $bus, $transport): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        $transport->push('42["update",1]', '42["update",2]', '42["update",3]', '42["update",4]');
        settle(0.03);

        $bus->release();
        settle(0.1);

        stopPlugin($plugin);
    });

    $recovered = array_values(array_filter(
        $bus->finished,
        static fn (mixed $job): bool => $job instanceof DispatchUpstreamMessage && $job->event instanceof UpstreamConnected && $job->event->isRecovery(),
    ));

    expect(jobKinds($bus->finished))->toBe(['connected', 'message:3', 'recovered', 'message:4'])
        ->and($recovered)->toHaveCount(1)
        ->and($recovered[0] instanceof DispatchUpstreamMessage ? $recovered[0]->event->source : null)->toBe('alpha');
});

it('reports the source not alive while every push fails, probes once per time-out and recovers with one sync', function (): void {
    $bus = new HangingBus;
    $bus->release();
    $bus->failures = PHP_INT_MAX;
    $transport = FakeTransport::withHandshake();
    upstream(['alpha' => sourceConfig(['publish' => null, 'outlet_timeout' => 0.02])], ['alpha' => new FakeConnector($transport)]);
    $logger = new RecordingLogger;
    $plugin = upstreamPlugin($logger, bus: $bus);

    runLoop(function () use ($plugin, $bus): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.1);

        expect($plugin->driver('alpha')?->isConnected())->toBeTrue()
            ->and(UpstreamStatus::alive('alpha'))->toBeFalse()
            ->and(count($bus->started))->toBeGreaterThan(1)
            ->and(count($bus->started))->toBeLessThanOrEqual(10)
            ->and($bus->finished)->toBe([]);

        $bus->failures = 0;
        settle(0.08);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue()
            ->and(jobKinds($bus->finished))->toBe(['recovered']);

        stopPlugin($plugin);
    });

    $failures = array_filter($logger->messages('warning'), static fn (string $line): bool => str_contains($line, 'queueing on [redis] failed: queue refused the push'));

    expect($failures)->toHaveCount(1);
});

it('keeps UpstreamConnected compatible with the constructor of the first version', function (): void {
    $connected = new UpstreamConnected('alpha', CarbonImmutable::now());

    expect($connected->reason)->toBe(UpstreamConnected::CONNECTED)
        ->and($connected->isRecovery())->toBeFalse()
        ->and(new UpstreamConnected('alpha', CarbonImmutable::now(), UpstreamConnected::RECOVERED)->isRecovery())->toBeTrue();
});
