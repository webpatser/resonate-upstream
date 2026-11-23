<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Plugin;

use Closure;
use Fledge\Async\CancelledException;
use Fledge\Async\DeferredFuture;
use Fledge\Async\Future;
use Fledge\Async\TimeoutCancellation;
use Psr\Log\LoggerInterface;
use SplQueue;
use Throwable;

use function Fledge\Async\async;
use function Fledge\Async\now;

/**
 * One outlet of a source (publish or dispatch), drained by its own fiber.
 *
 * push() never suspends and does no I/O, so the read fiber that calls it
 * keeps answering pings whatever the outlet does. The outlet holds at most
 * $capacity deliveries; when it is full, the oldest is dropped and that is
 * logged at most once a minute. Each delivery runs in its own fiber and may
 * take $timeout seconds. One that takes longer is left running and the
 * outlet waits for it before starting the next, so a hanging queue or
 * channel costs one fiber, never one per message.
 *
 * An announcement (see announce()) is never dropped, and at most one waits
 * at a time. A delivery that is dropped or fails leaves a gap. With a
 * $resync factory, the outlet then queues one announcement built by it, so
 * the application learns that it missed messages; a gap that opens before
 * an announcement starts is covered by it. After a failure the outlet waits
 * $timeout seconds before it queues that announcement, unless a later
 * delivery succeeds first, so a queue that refuses every push is probed once
 * per time-out instead of in a tight loop.
 *
 * @internal
 */
final class Outlet
{
    /**
     * A delivery that has run this many time-outs counts as hanging for
     * {@see self::healthy()}, so one slow push does not count yet.
     */
    public const int HANGING_AFTER_TIMEOUTS = 2;

    /** @var SplQueue<array{delivery: Closure(): void, announcement: bool}> */
    private SplQueue $pending;

    /** @var DeferredFuture<null>|null */
    private ?DeferredFuture $signal = null;

    /** @var Future<Throwable|null>|null */
    private ?Future $stalled = null;

    private ?float $busySince = null;

    private bool $running = false;

    private bool $closed = false;

    private int $dropped = 0;

    private bool $announcementWaiting = false;

    private bool $gap = false;

    private bool $lostSinceCheck = false;

    private bool $failing = false;

    private float $retryAt = 0.0;

    /**
     * @param  string  $name  How the log names this outlet, for example `publishing to [channel]`.
     * @param  int  $capacity  Deliveries held at most; the oldest is dropped beyond that.
     * @param  float  $timeout  Seconds one delivery may take before the outlet stops waiting for it.
     * @param  (Closure(): (Closure(): void))|null  $resync  Builds the announcement queued after a gap; null queues none.
     */
    public function __construct(
        private readonly string $name,
        private readonly int $capacity,
        private readonly float $timeout,
        private readonly LoggerInterface $logger,
        private readonly Throttle $throttle,
        private readonly ?Closure $resync = null,
    ) {
        $this->pending = new SplQueue;
    }

    /**
     * Queue a delivery. Never suspends, never throws.
     *
     * @param  Closure(): void  $delivery
     */
    public function push(Closure $delivery): void
    {
        if ($this->closed) {
            return;
        }

        if ($this->pending->count() >= max(1, $this->capacity) && ! $this->dropOldest()) {
            $this->lose();
            $this->reportDrop();
            $this->queueResync();

            return;
        }

        $this->pending->enqueue(['delivery' => $delivery, 'announcement' => false]);
        $this->queueResync();
        $this->start();
        $this->wake();
    }

    /**
     * Queue an announcement, such as a (re)connect. It is never dropped and
     * replaces an announcement that is still waiting. Never suspends.
     *
     * @param  Closure(): void  $delivery
     */
    public function announce(Closure $delivery): void
    {
        if ($this->closed) {
            return;
        }

        $this->enqueueAnnouncement($delivery);
        $this->start();
        $this->wake();
    }

    /**
     * Accept nothing more; what is waiting is still delivered unless the
     * outlet hangs.
     */
    public function close(): void
    {
        $this->closed = true;
        $this->wake();
    }

    /**
     * Deliveries waiting, not counting one in progress.
     */
    public function pending(): int
    {
        return $this->pending->count();
    }

    /**
     * Whether a delivery overran its time-out and has not finished yet.
     */
    public function isStalled(): bool
    {
        return $this->stalled !== null;
    }

    /**
     * Whether the outlet delivers, judged since the previous call: false
     * while a delivery has been running for {@see self::HANGING_AFTER_TIMEOUTS}
     * time-outs, while the latest delivery failed, and once after a message
     * was dropped.
     */
    public function healthy(): bool
    {
        $lost = $this->lostSinceCheck;
        $this->lostSinceCheck = false;

        if ($lost || $this->failing) {
            return false;
        }

        return $this->busySince === null || now() - $this->busySince < self::HANGING_AFTER_TIMEOUTS * $this->timeout;
    }

    private function start(): void
    {
        if ($this->running) {
            return;
        }

        $this->running = true;

        async(function (): void {
            try {
                $this->drain();
            } catch (Throwable $e) {
                $this->logger->error(sprintf('%s stopped unexpectedly: %s', $this->name, $e->getMessage()), ['exception' => $e]);
            } finally {
                $this->running = false;
            }
        })->ignore();
    }

    private function drain(): void
    {
        while (true) {
            if ($this->stalled !== null) {
                if (! $this->waitForStalled($this->stalled)) {
                    return;
                }

                continue;
            }

            if ($this->pending->isEmpty()) {
                if ($this->closed) {
                    return;
                }

                $this->idle();

                continue;
            }

            $entry = $this->pending->dequeue();

            if ($entry['announcement']) {
                $this->announcementWaiting = false;
                $this->gap = false;
            }

            $this->deliver($entry['delivery']);
        }
    }

    /**
     * Wait for the next push; with a gap still to announce, only until the
     * announcement may be queued.
     */
    private function idle(): void
    {
        /** @var DeferredFuture<null> $signal */
        $signal = new DeferredFuture;
        $this->signal = $signal;

        if (! $this->resyncDue()) {
            $signal->getFuture()->await();

            return;
        }

        try {
            $signal->getFuture()->await(new TimeoutCancellation(max(0.001, $this->retryAt - now())));
        } catch (CancelledException) {
            if ($this->signal === $signal) {
                $this->signal = null;
            }
        }

        $this->queueResync();
    }

    /**
     * @param  Closure(): void  $delivery
     */
    private function deliver(Closure $delivery): void
    {
        $this->busySince = now();

        /** @var Future<Throwable|null> $future */
        $future = async(static function () use ($delivery): ?Throwable {
            try {
                $delivery();

                return null;
            } catch (Throwable $e) {
                return $e;
            }
        });

        try {
            $failure = $future->await(new TimeoutCancellation($this->timeout));
        } catch (CancelledException) {
            $this->stalled = $future;

            if ($this->throttle->allows($this->name.':stalled')) {
                $this->logger->warning(sprintf(
                    '%s did not finish within %.1f s; holding further messages until it does (the oldest are dropped once %d are waiting).',
                    $this->name,
                    $this->timeout,
                    $this->capacity,
                ));
            }

            return;
        }

        $this->finished($failure);
    }

    /**
     * Wait for a delivery that overran its time-out.
     *
     * @param  Future<Throwable|null>  $stalled
     * @return bool Whether to go on draining.
     */
    private function waitForStalled(Future $stalled): bool
    {
        try {
            $failure = $stalled->await(new TimeoutCancellation($this->timeout));
        } catch (CancelledException) {
            if (! $this->closed) {
                return true;
            }

            $stalled->ignore();
            $this->stalled = null;
            $this->busySince = null;

            $this->logger->warning(sprintf('%s still hangs at shutdown; %d waiting messages dropped.', $this->name, $this->pending->count()));

            while (! $this->pending->isEmpty()) {
                $this->pending->dequeue();
            }

            return false;
        }

        $this->stalled = null;
        $this->throttle->forget($this->name.':stalled');
        $this->logger->info(sprintf('%s is moving again.', $this->name));
        $this->finished($failure);

        return true;
    }

    /**
     * A delivery ended, in time or after a stall.
     */
    private function finished(?Throwable $failure): void
    {
        $this->busySince = null;

        if ($failure === null) {
            $this->failing = false;
            $this->retryAt = 0.0;
            $this->queueResync();

            return;
        }

        $this->failing = true;
        $this->retryAt = now() + $this->timeout;
        $this->lose();

        if ($this->throttle->allows($this->name.':failed')) {
            $this->logger->warning(sprintf('%s failed: %s', $this->name, $failure->getMessage()));
        }
    }

    /**
     * Drop the oldest delivery that is not an announcement.
     *
     * @return bool Whether one was dropped.
     */
    private function dropOldest(): bool
    {
        foreach ($this->pending as $index => $entry) {
            if (! $entry['announcement']) {
                $this->pending->offsetUnset($index);
                $this->lose();
                $this->reportDrop();

                return true;
            }
        }

        return false;
    }

    private function reportDrop(): void
    {
        $this->dropped++;

        if ($this->throttle->allows($this->name.':dropped')) {
            $this->logger->warning(sprintf(
                '%s is falling behind; dropped the oldest of %d waiting messages (%d dropped since the last report).',
                $this->name,
                $this->capacity,
                $this->dropped,
            ));
            $this->dropped = 0;
        }
    }

    private function lose(): void
    {
        $this->gap = true;
        $this->lostSinceCheck = true;
    }

    private function resyncDue(): bool
    {
        return $this->resync !== null && $this->gap && ! $this->announcementWaiting && ! $this->closed;
    }

    /**
     * Queue the announcement for a gap once it is due.
     */
    private function queueResync(): void
    {
        if (! $this->resyncDue() || now() < $this->retryAt || $this->resync === null) {
            return;
        }

        $this->enqueueAnnouncement(($this->resync)());
        $this->start();
    }

    /**
     * @param  Closure(): void  $delivery
     */
    private function enqueueAnnouncement(Closure $delivery): void
    {
        if ($this->announcementWaiting) {
            foreach ($this->pending as $index => $entry) {
                if ($entry['announcement']) {
                    $this->pending->offsetUnset($index);

                    break;
                }
            }
        }

        $this->pending->enqueue(['delivery' => $delivery, 'announcement' => true]);
        $this->announcementWaiting = true;
    }

    private function wake(): void
    {
        $signal = $this->signal;

        if ($signal !== null) {
            $this->signal = null;
            $signal->complete();
        }
    }
}
