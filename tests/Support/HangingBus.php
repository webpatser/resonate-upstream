<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Fledge\Async\DeferredFuture;
use Illuminate\Contracts\Bus\Dispatcher;
use LogicException;
use RuntimeException;

/**
 * A bus whose dispatch() suspends until release(), like a queue connection
 * that accepted the TCP connection but never answers, and that can be told
 * to refuse the next pushes at once.
 */
final class HangingBus implements Dispatcher
{
    /** @var list<mixed> */
    public array $started = [];

    /** @var list<mixed> */
    public array $finished = [];

    /**
     * Pushes still to fail, at once, before the bus hangs or delivers.
     */
    public int $failures = 0;

    /** @var DeferredFuture<null> */
    private DeferredFuture $gate;

    public function __construct()
    {
        $this->gate = new DeferredFuture;
    }

    /**
     * Let every waiting and later dispatch through.
     */
    public function release(): void
    {
        if (! $this->gate->isComplete()) {
            $this->gate->complete();
        }
    }

    public function dispatch($command): mixed
    {
        $this->started[] = $command;

        if ($this->failures > 0) {
            $this->failures--;

            throw new RuntimeException('queue refused the push');
        }

        $this->gate->getFuture()->await();
        $this->finished[] = $command;

        return null;
    }

    public function dispatchSync($command, $handler = null): mixed
    {
        throw new LogicException('Not used.');
    }

    public function dispatchNow($command, $handler = null): mixed
    {
        throw new LogicException('Not used.');
    }

    public function dispatchAfterResponse($command, $handler = null): void
    {
        throw new LogicException('Not used.');
    }

    public function chain($jobs = null): mixed
    {
        throw new LogicException('Not used.');
    }

    public function hasCommandHandler($command): bool
    {
        return false;
    }

    public function getCommandHandler($command): mixed
    {
        return null;
    }

    public function pipeThrough(array $pipes): self
    {
        return $this;
    }

    public function map(array $map): self
    {
        return $this;
    }
}
