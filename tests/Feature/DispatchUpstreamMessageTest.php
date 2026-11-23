<?php

declare(strict_types=1);

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Support\Facades\Event;
use Webpatser\ResonateUpstream\Events\UpstreamConnected;
use Webpatser\ResonateUpstream\Events\UpstreamMessageReceived;
use Webpatser\ResonateUpstream\Jobs\DispatchUpstreamMessage;

it('fires the carried event in the worker', function (UpstreamMessageReceived|UpstreamConnected $event): void {
    Event::fake();

    $job = unserialize(serialize(new DispatchUpstreamMessage($event)->onConnection('redis')->onQueue('upstream')));

    expect($job)->toBeInstanceOf(DispatchUpstreamMessage::class)
        ->and($job->connection)->toBe('redis')
        ->and($job->queue)->toBe('upstream')
        ->and($job->displayName())->toBe(DispatchUpstreamMessage::class.' [alpha]');

    $job->handle(app(Dispatcher::class));

    Event::assertDispatched($event::class, fn (object $fired): bool => $fired == $event);
})->with([
    'message' => fn () => new UpstreamMessageReceived('alpha', 'update', ['id' => 1], [['id' => 1]], CarbonImmutable::parse('2026-11-23 14:00:00')),
    'connected' => fn () => new UpstreamConnected('alpha', CarbonImmutable::parse('2026-11-23 14:00:00')),
]);
