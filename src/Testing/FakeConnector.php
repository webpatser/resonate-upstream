<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Testing;

use Fledge\Async\Cancellation;
use Throwable;
use Webpatser\ResonateUpstream\Contracts\Transport;
use Webpatser\ResonateUpstream\Contracts\TransportConnector;
use Webpatser\ResonateUpstream\Transport\ConnectFailed;

/**
 * Hands out scripted transports, or throws scripted failures, one per
 * connect() call. Once the script runs out, every connect fails.
 */
final class FakeConnector implements TransportConnector
{
    /** @var list<Transport|Throwable> */
    private array $script = [];

    private int $attempts = 0;

    public function __construct(Transport|Throwable ...$script)
    {
        $this->then(...$script);
    }

    /**
     * Append transports or failures to the script.
     */
    public function then(Transport|Throwable ...$next): self
    {
        foreach ($next as $item) {
            $this->script[] = $item;
        }

        return $this;
    }

    #[\Override]
    public function connect(?Cancellation $cancellation = null): Transport
    {
        $this->attempts++;

        if ($cancellation?->isRequested() === true) {
            throw new ConnectFailed('The connect was cancelled.');
        }

        $next = array_shift($this->script);

        if ($next === null) {
            throw new ConnectFailed('No scripted transport left.');
        }

        if ($next instanceof Throwable) {
            throw $next;
        }

        return $next;
    }

    /**
     * Number of connect() calls so far.
     */
    public function attempts(): int
    {
        return $this->attempts;
    }
}
