<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Cache;
use Webpatser\ResonateUpstream\Events\UpstreamConnected;
use Webpatser\ResonateUpstream\Jobs\DispatchUpstreamMessage;
use Webpatser\ResonateUpstream\Plugin\Jitter;
use Webpatser\ResonateUpstream\State\Claim;
use Webpatser\ResonateUpstream\State\Ownership;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;
use Webpatser\ResonateUpstream\Tests\Support\FlakyStore;
use Webpatser\ResonateUpstream\Tests\Support\HangingStore;
use Webpatser\ResonateUpstream\Tests\Support\RecordingLogger;
use Webpatser\ResonateUpstream\Tests\Support\RecordingPluginContext;
use Webpatser\ResonateUpstream\UpstreamPlugin;
use Webpatser\ResonateUpstream\UpstreamStatus;

const OLD_RANK = 1_000;

const NEW_RANK = 2_000;

/**
 * Boot an "old" process for source alpha whose connector hands out $transports in order.
 */
function oldProcess(FakeConnector $connector, ?RecordingLogger $logger = null): UpstreamPlugin
{
    upstream(['alpha' => sourceConfig()], ['alpha' => $connector]);
    $plugin = upstreamPlugin($logger, OLD_RANK);
    $plugin->boot(new RecordingPluginContext);

    return $plugin;
}

/**
 * Boot a "new" process for source alpha, as `resonate:reload` does.
 */
function newProcess(FakeConnector $connector, ?RecordingLogger $logger = null): UpstreamPlugin
{
    upstream(['alpha' => sourceConfig()], ['alpha' => $connector]);
    $plugin = upstreamPlugin($logger, NEW_RANK);
    $plugin->boot(new RecordingPluginContext);

    return $plugin;
}

function ownerRank(): ?int
{
    return app(Ownership::class)->current('alpha')?->rank;
}

/**
 * @param  list<FakeTransport>  $transports
 */
function openConnections(array $transports): int
{
    return count(array_filter($transports, static fn (FakeTransport $transport): bool => ! $transport->isClosed()));
}

it('lets the new process win a normal reload; the old one closes within one check and stays down', function (): void {
    Bus::fake();
    $old = FakeTransport::withHandshake('old');
    $new = FakeTransport::withHandshake('new');
    $oldConnector = new FakeConnector($old);

    runLoop(function () use ($old, $new, $oldConnector): void {
        $oldPlugin = oldProcess($oldConnector);
        settle(0.05);

        expect($oldPlugin->owns('alpha'))->toBeTrue()
            ->and(ownerRank())->toBe(OLD_RANK);

        $newPlugin = newProcess(new FakeConnector($new));
        settle(0.05);

        expect($old->isClosed())->toBeTrue()
            ->and($oldPlugin->handedOver('alpha'))->toBeTrue()
            ->and($oldPlugin->finished('alpha'))->toBeFalse()
            ->and($newPlugin->owns('alpha'))->toBeTrue()
            ->and($new->isClosed())->toBeFalse()
            ->and(ownerRank())->toBe(NEW_RANK)
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        settle(0.05);

        expect($oldConnector->attempts())->toBe(1)
            ->and(openConnections([$old, $new]))->toBe(1);

        stopPlugin($newPlugin);
        stopPlugin($oldPlugin);
    });

    Bus::assertDispatchedTimes(DispatchUpstreamMessage::class, 2);
});

it('still lets the newest process win when the cache was flushed just before the reload', function (): void {
    Bus::fake();
    $old = FakeTransport::withHandshake('old');
    $new = FakeTransport::withHandshake('new');
    $oldConnector = new FakeConnector($old);

    runLoop(function () use ($old, $new, $oldConnector): void {
        $oldPlugin = oldProcess($oldConnector);
        settle(0.05);

        Cache::flush();
        $newPlugin = newProcess(new FakeConnector($new));
        settle(0.1);

        expect($old->isClosed())->toBeTrue()
            ->and($new->isClosed())->toBeFalse()
            ->and($newPlugin->owns('alpha'))->toBeTrue()
            ->and($oldPlugin->owns('alpha'))->toBeFalse()
            ->and(ownerRank())->toBe(NEW_RANK)
            ->and($oldConnector->attempts())->toBe(1);

        stopPlugin($newPlugin);
        stopPlugin($oldPlugin);
    });
});

it('keeps exactly one connection when the cache is flushed while the old process drains', function (): void {
    Bus::fake();
    $old = FakeTransport::withHandshake('old');
    $new = FakeTransport::withHandshake('new');
    $oldConnector = new FakeConnector($old, FakeTransport::withHandshake('old-again'));

    runLoop(function () use ($new, $oldConnector): void {
        $oldPlugin = oldProcess($oldConnector);
        settle(0.05);

        $newPlugin = newProcess(new FakeConnector($new));
        settle(0.05);

        expect($oldPlugin->handedOver('alpha'))->toBeTrue();

        Cache::flush();
        settle(0.1);

        expect($oldConnector->attempts())->toBe(1)
            ->and($oldPlugin->owns('alpha'))->toBeFalse()
            ->and($newPlugin->owns('alpha'))->toBeTrue()
            ->and($new->isClosed())->toBeFalse()
            ->and(ownerRank())->toBe(NEW_RANK)
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        stopPlugin($newPlugin);
        stopPlugin($oldPlugin);
    });
});

it('lets the old process take over with a new connection once the new one claimed and died', function (): void {
    Bus::fake();
    $first = FakeTransport::withHandshake('first');
    $second = FakeTransport::withHandshake('second');
    $logger = new RecordingLogger;

    runLoop(function () use ($first, $second, $logger): void {
        $ownership = app(Ownership::class);
        $plugin = oldProcess(new FakeConnector($first, $second), $logger);
        settle(0.05);

        $firstDriver = $plugin->driver('alpha');

        // A newer process claims, connects, and dies without cleaning up.
        $ownership->write(new Claim('alpha', 'dead-process', NEW_RANK, $ownership->now(), true));
        settle(0.05);

        expect($plugin->handedOver('alpha'))->toBeTrue()
            ->and($first->isClosed())->toBeTrue();

        $this->travel(30)->seconds();
        settle(0.05);

        expect($plugin->owns('alpha'))->toBeFalse()
            ->and($second->sent())->toBe([]);

        $this->travel(11)->seconds();
        settle(0.05);

        expect($plugin->owns('alpha'))->toBeTrue()
            ->and($plugin->driver('alpha'))->not->toBe($firstDriver)
            ->and($firstDriver?->isStopped())->toBeTrue()
            ->and($plugin->driver('alpha')?->isConnected())->toBeTrue()
            ->and($second->sent())->toBe(['40', '42["join","lobby"]'])
            ->and(ownerRank())->toBe(OLD_RANK)
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue()
            ->and(implode("\n", $logger->messages('info')))->toContain('this process connects again');

        stopPlugin($plugin);
    });

    expect(Bus::dispatched(DispatchUpstreamMessage::class, fn (DispatchUpstreamMessage $job): bool => $job->event instanceof UpstreamConnected))->toHaveCount(2);
});

it('keeps the old connection until the new process is connected, then hands over once', function (): void {
    Bus::fake();
    $old = FakeTransport::withHandshake('old');
    $new = new FakeTransport;
    $oldLogger = new RecordingLogger;

    runLoop(function () use ($old, $new, $oldLogger): void {
        $oldPlugin = oldProcess(new FakeConnector($old), $oldLogger);
        settle(0.05);

        $newPlugin = newProcess(new FakeConnector($new));
        settle(0.05);

        expect($newPlugin->owns('alpha'))->toBeTrue()
            ->and(ownerRank())->toBe(NEW_RANK)
            ->and($newPlugin->driver('alpha')?->isConnected())->toBeFalse()
            ->and($oldPlugin->owns('alpha'))->toBeTrue()
            ->and($oldPlugin->handedOver('alpha'))->toBeFalse()
            ->and($old->isClosed())->toBeFalse();

        $new->push(
            '0{"sid":"engine","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}',
            '40{"sid":"new"}',
        );
        settle(0.05);

        expect($old->isClosed())->toBeTrue()
            ->and($oldPlugin->handedOver('alpha'))->toBeTrue()
            ->and($newPlugin->owns('alpha'))->toBeTrue()
            ->and(openConnections([$old, $new]))->toBe(1)
            ->and(ownerRank())->toBe(NEW_RANK)
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        settle(0.05);

        expect($oldPlugin->owns('alpha'))->toBeFalse();

        stopPlugin($newPlugin);
        stopPlugin($oldPlugin);
    });

    $info = $oldLogger->messages('info');
    $deferred = array_filter($info, static fn (string $line): bool => str_contains($line, 'keeping this connection until that one is connected'));
    $handedOver = array_filter($info, static fn (string $line): bool => str_contains($line, 'holds the source and is connected; closing this connection'));

    expect($deferred)->toHaveCount(1)
        ->and($handedOver)->toHaveCount(1);
});

it('keeps the old connection when the new process claims but never connects', function (): void {
    Bus::fake();
    $old = FakeTransport::withHandshake('old');
    $oldConnector = new FakeConnector($old);

    runLoop(function () use ($old, $oldConnector): void {
        $oldPlugin = oldProcess($oldConnector);
        settle(0.05);

        $newPlugin = newProcess(new FakeConnector);
        settle(0.1);

        expect($newPlugin->owns('alpha'))->toBeTrue()
            ->and($newPlugin->driver('alpha')?->isConnected())->toBeFalse()
            ->and(ownerRank())->toBe(NEW_RANK)
            ->and($oldPlugin->owns('alpha'))->toBeTrue()
            ->and($old->isClosed())->toBeFalse()
            ->and(UpstreamStatus::alive('alpha'))->toBeFalse();

        stopPlugin($newPlugin);
        settle(0.05);

        expect(ownerRank())->toBe(OLD_RANK)
            ->and($old->isClosed())->toBeFalse()
            ->and($oldConnector->attempts())->toBe(1)
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        stopPlugin($oldPlugin);
    });
});

it('keeps the old connection when the new claim goes stale before it connects, and renews its own record', function (): void {
    Bus::fake();
    $old = FakeTransport::withHandshake('old');
    $oldConnector = new FakeConnector($old);

    runLoop(function () use ($old, $oldConnector): void {
        $ownership = app(Ownership::class);
        $plugin = oldProcess($oldConnector);
        settle(0.05);

        $ownership->write(new Claim('alpha', 'connecting-process', NEW_RANK, $ownership->now(), false));
        settle(0.05);

        expect($plugin->owns('alpha'))->toBeTrue()
            ->and($old->isClosed())->toBeFalse()
            ->and(ownerRank())->toBe(NEW_RANK);

        $this->travel(41)->seconds();
        settle(0.05);

        expect($plugin->owns('alpha'))->toBeTrue()
            ->and($plugin->handedOver('alpha'))->toBeFalse()
            ->and($old->isClosed())->toBeFalse()
            ->and($oldConnector->attempts())->toBe(1)
            ->and(ownerRank())->toBe(OLD_RANK)
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        stopPlugin($plugin);
    });
});

it('lets no hanging cache call block a check, piles up nothing and starts or stops nothing on it', function (): void {
    Bus::fake();
    Cache::extend('hanging', fn () => Cache::repository(new HangingStore));
    config()->set('cache.stores.hanging', ['driver' => 'hanging']);
    config()->set('resonate-upstream.cache.store', 'hanging');

    $old = FakeTransport::withHandshake('old');
    $new = FakeTransport::withHandshake('new');
    $oldLogger = new RecordingLogger;
    $newLogger = new RecordingLogger;
    $oldConnector = new FakeConnector($old, FakeTransport::withHandshake('old-again'));

    runLoop(function () use ($old, $new, $oldLogger, $newLogger, $oldConnector): void {
        $oldPlugin = oldProcess($oldConnector, $oldLogger);
        settle(0.05);

        HangingStore::$hanging = true;
        settle(0.1);

        expect($oldPlugin->owns('alpha'))->toBeTrue()
            ->and($old->isClosed())->toBeFalse()
            ->and(HangingStore::$waiting)->toBe(1);

        $newPlugin = newProcess(new FakeConnector($new), $newLogger);
        settle(0.1);

        expect($newPlugin->owns('alpha'))->toBeTrue()
            ->and($new->isClosed())->toBeFalse()
            ->and($old->isClosed())->toBeFalse()
            ->and($oldPlugin->owns('alpha'))->toBeTrue()
            ->and(HangingStore::$waiting)->toBe(2)
            ->and(HangingStore::$hung)->toBe(2);

        HangingStore::release();
        settle(0.1);

        expect($old->isClosed())->toBeTrue()
            ->and($oldPlugin->handedOver('alpha'))->toBeTrue()
            ->and($newPlugin->owns('alpha'))->toBeTrue()
            ->and(openConnections([$old, $new]))->toBe(1)
            ->and(ownerRank())->toBe(NEW_RANK)
            ->and($oldConnector->attempts())->toBe(1);

        stopPlugin($newPlugin);
        stopPlugin($oldPlugin);
    });

    expect(implode("\n", $oldLogger->messages('warning')))->toContain('the cache did not answer within')
        ->and(implode("\n", $newLogger->messages('warning')))->toContain('connecting anyway');
});

it('spreads the ownership check interval with the jitter', function (): void {
    Bus::fake();
    $draws = 0;
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector(FakeTransport::withHandshake())]);
    $plugin = app()->make(UpstreamPlugin::class, [
        'logger' => new RecordingLogger,
        'rank' => OLD_RANK,
        'jitter' => new Jitter(0.1, function () use (&$draws): float {
            $draws++;

            return 1.0;
        }),
    ]);

    runLoop(function () use ($plugin): void {
        $plugin->boot(new RecordingPluginContext);
        settle(0.05);

        stopPlugin($plugin);
    });

    expect($draws)->toBeGreaterThan(1);
});

it('keeps the connection up while the cache store is unreachable and lets nothing escape', function (): void {
    Bus::fake();
    Cache::extend('flaky', fn () => Cache::repository(new FlakyStore));
    config()->set('cache.stores.flaky', ['driver' => 'flaky']);
    config()->set('resonate-upstream.cache.store', 'flaky');

    $old = FakeTransport::withHandshake('old');
    $new = FakeTransport::withHandshake('new');
    $oldLogger = new RecordingLogger;
    $newLogger = new RecordingLogger;
    $oldConnector = new FakeConnector($old, FakeTransport::withHandshake('old-again'));

    runLoop(function () use ($old, $new, $oldLogger, $newLogger, $oldConnector): void {
        $oldPlugin = oldProcess($oldConnector, $oldLogger);
        settle(0.05);

        expect(UpstreamStatus::alive('alpha'))->toBeTrue();

        FlakyStore::$failing = true;
        settle(0.05);

        expect($oldPlugin->owns('alpha'))->toBeTrue()
            ->and($old->isClosed())->toBeFalse()
            ->and(UpstreamStatus::alive('alpha'))->toBeFalse()
            ->and(FlakyStore::$failures)->toBeGreaterThan(2);

        $newPlugin = newProcess(new FakeConnector($new), $newLogger);
        settle(0.05);

        expect($newPlugin->owns('alpha'))->toBeTrue()
            ->and($new->isClosed())->toBeFalse()
            ->and($old->isClosed())->toBeFalse();

        FlakyStore::$failing = false;
        settle(0.1);

        expect($old->isClosed())->toBeTrue()
            ->and($oldPlugin->handedOver('alpha'))->toBeTrue()
            ->and($newPlugin->owns('alpha'))->toBeTrue()
            ->and(openConnections([$old, $new]))->toBe(1)
            ->and(UpstreamStatus::alive('alpha'))->toBeTrue();

        FlakyStore::$failing = true;
        $this->travel(60)->seconds();
        settle(0.05);

        expect($oldPlugin->owns('alpha'))->toBeFalse()
            ->and($oldConnector->attempts())->toBe(1)
            ->and($newPlugin->owns('alpha'))->toBeTrue();

        FlakyStore::$failing = false;
        stopPlugin($newPlugin);
        stopPlugin($oldPlugin);
    });

    $checkFailures = array_filter($oldLogger->messages('warning'), static fn (string $line): bool => str_contains($line, 'ownership check failed'));

    expect($checkFailures)->toHaveCount(1)
        ->and(implode("\n", $newLogger->messages('warning')))->toContain('connecting anyway');
});
