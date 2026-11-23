<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Jobs;

use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Contracts\Queue\ShouldQueue;
use Webpatser\ResonateUpstream\Events\UpstreamConnected;
use Webpatser\ResonateUpstream\Events\UpstreamMessageReceived;

/**
 * Carries an upstream event from the Resonate server to a queue worker and
 * fires it there, so application listeners never run in the server process.
 * Listen for the events, not for this job.
 *
 * @internal
 */
final class DispatchUpstreamMessage implements ShouldQueue
{
    /**
     * The queue connection, read by Laravel's bus dispatcher.
     */
    public ?string $connection = null;

    /**
     * The queue name, read by Laravel's bus dispatcher.
     */
    public ?string $queue = null;

    public function __construct(public readonly UpstreamMessageReceived|UpstreamConnected $event) {}

    public function onConnection(?string $connection): self
    {
        $this->connection = $connection;

        return $this;
    }

    public function onQueue(?string $queue): self
    {
        $this->queue = $queue;

        return $this;
    }

    public function handle(Dispatcher $events): void
    {
        $events->dispatch($this->event);
    }

    /**
     * The name shown by queue monitors.
     */
    public function displayName(): string
    {
        return self::class.' ['.$this->event->source.']';
    }
}
