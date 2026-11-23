<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Closure;
use Fledge\Async\Cancellation;
use Fledge\Async\CancelledException;

/**
 * A cancellation that counts its live subscriptions, like the long-lived
 * stop signal a client hands to every connect.
 */
final class CountingCancellation implements Cancellation
{
    /** @var array<string, Closure> */
    private array $callbacks = [];

    private int $next = 0;

    private bool $requested = false;

    public function subscribe(Closure $callback): string
    {
        $id = 's'.++$this->next;
        $this->callbacks[$id] = $callback;

        return $id;
    }

    public function unsubscribe(string $id): void
    {
        unset($this->callbacks[$id]);
    }

    public function isRequested(): bool
    {
        return $this->requested;
    }

    public function throwIfRequested(): void
    {
        if ($this->requested) {
            throw new CancelledException;
        }
    }

    /**
     * Request cancellation and call every subscriber.
     */
    public function cancel(): void
    {
        $this->requested = true;

        foreach ($this->callbacks as $callback) {
            $callback(new CancelledException);
        }
    }

    public function subscriptions(): int
    {
        return count($this->callbacks);
    }
}
