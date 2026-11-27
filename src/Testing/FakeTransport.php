<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Testing;

use Fledge\Loop;
use Fledge\Loop\Suspension;
use Webpatser\ResonateUpstream\Contracts\Transport;
use Webpatser\ResonateUpstream\Transport\ReceiveTimedOut;
use Webpatser\ResonateUpstream\Transport\TransportClosed;

/**
 * Scriptable in-memory transport for tests. No network.
 *
 * Inbound frames, simulated time-outs and a simulated peer disconnect are
 * queued in order and handed out by receive(). With nothing queued, receive()
 * suspends until something is pushed, the transport is closed, or the given
 * time-out elapses on the event loop. Everything sent is recorded.
 */
final class FakeTransport implements Transport
{
    /** @var list<array{0: 'frame'|'timeout'|'drop', 1: string}> */
    private array $script = [];

    /** @var list<string> */
    private array $sent = [];

    /** @var list<float|null> */
    private array $receiveTimeouts = [];

    private bool $closed = false;

    private int $closeCalls = 0;

    /** @var Suspension<bool>|null */
    private ?Suspension $waiting = null;

    /**
     * A transport that answers a client handshake: an open packet and `40{sid}`.
     */
    public static function withHandshake(string $sid = 'socket-sid', int $pingInterval = 25000, int $pingTimeout = 20000): self
    {
        $open = json_encode([
            'sid' => 'engine-sid',
            'upgrades' => [],
            'pingInterval' => $pingInterval,
            'pingTimeout' => $pingTimeout,
            'maxPayload' => 1000000,
        ], JSON_THROW_ON_ERROR);

        return new self()->push('0'.$open, '40'.json_encode(['sid' => $sid], JSON_THROW_ON_ERROR));
    }

    /**
     * Queue inbound frames.
     */
    public function push(string ...$frames): self
    {
        foreach ($frames as $frame) {
            $this->script[] = ['frame', $frame];
        }

        $this->wake();

        return $this;
    }

    /**
     * Queue a receive time-out, as if the peer had gone silent.
     */
    public function timeOut(): self
    {
        $this->script[] = ['timeout', ''];
        $this->wake();

        return $this;
    }

    /**
     * Queue a disconnect by the peer: receive() returns null from then on.
     */
    public function drop(): self
    {
        $this->script[] = ['drop', ''];
        $this->wake();

        return $this;
    }

    #[\Override]
    public function send(string $frame): void
    {
        if ($this->closed) {
            throw new TransportClosed('The fake transport is closed.');
        }

        $this->sent[] = $frame;
    }

    #[\Override]
    public function receive(?float $timeout = null): ?string
    {
        $this->receiveTimeouts[] = $timeout;

        while (true) {
            if ($this->closed) {
                return null;
            }

            $next = array_shift($this->script);

            if ($next !== null) {
                [$kind, $frame] = $next;

                if ($kind === 'frame') {
                    return $frame;
                }

                if ($kind === 'timeout') {
                    throw new ReceiveTimedOut($timeout ?? 0.0);
                }

                $this->closed = true;

                return null;
            }

            if ($this->wait($timeout)) {
                throw new ReceiveTimedOut($timeout ?? 0.0);
            }
        }
    }

    #[\Override]
    public function close(): void
    {
        $this->closeCalls++;

        if ($this->closed) {
            return;
        }

        $this->closed = true;
        $this->wake();
    }

    #[\Override]
    public function isClosed(): bool
    {
        return $this->closed;
    }

    /**
     * Frames sent so far, oldest first.
     *
     * @return list<string>
     */
    public function sent(): array
    {
        return $this->sent;
    }

    /**
     * The time-out passed to every receive() call, oldest first.
     *
     * @return list<float|null>
     */
    public function receiveTimeouts(): array
    {
        return $this->receiveTimeouts;
    }

    public function closeCalls(): int
    {
        return $this->closeCalls;
    }

    /**
     * Suspend until woken or timed out.
     *
     * @return bool Whether the time-out elapsed.
     */
    private function wait(?float $timeout): bool
    {
        /** @var Suspension<bool> $suspension */
        $suspension = Loop::getSuspension();
        $this->waiting = $suspension;

        $timer = $timeout === null ? null : Loop::delay(max(0.0, $timeout), function () use ($suspension): void {
            if ($this->waiting === $suspension) {
                $this->waiting = null;
                $suspension->resume(true);
            }
        });

        try {
            return $suspension->suspend() === true;
        } finally {
            if ($timer !== null) {
                Loop::cancel($timer);
            }
        }
    }

    private function wake(): void
    {
        $suspension = $this->waiting;

        if ($suspension !== null) {
            $this->waiting = null;
            $suspension->resume(false);
        }
    }
}
