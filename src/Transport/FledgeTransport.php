<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Transport;

use Fledge\Async\CancelledException;
use Fledge\Async\TimeoutCancellation;
use Fledge\Async\WebSocket\Client\WebsocketConnection;
use Fledge\Async\WebSocket\WebsocketClosedException;
use Throwable;
use Webpatser\ResonateUpstream\Contracts\Transport;

/**
 * Transport over a Fledge websocket connection.
 *
 * Fledge has no read time-out of its own: a cancelled receive() leaves the
 * connection open, which is exactly the contract of {@see Transport::receive()}.
 * close() waits for the peer's close frame, up to Fledge's close period (3 s).
 *
 * @internal
 */
final class FledgeTransport implements Transport
{
    private bool $closing = false;

    public function __construct(private readonly WebsocketConnection $connection) {}

    #[\Override]
    public function send(string $frame): void
    {
        if ($this->closing || $this->connection->isClosed()) {
            throw new TransportClosed('The websocket connection is closed.');
        }

        try {
            $this->connection->sendText($frame);
        } catch (WebsocketClosedException $e) {
            throw new TransportClosed('The websocket connection is closed: '.$e->getMessage(), 0, $e);
        }
    }

    #[\Override]
    public function receive(?float $timeout = null): ?string
    {
        $cancellation = $timeout === null ? null : new TimeoutCancellation(max(0.0, $timeout));

        try {
            $message = $this->connection->receive($cancellation);

            return $message?->buffer($cancellation);
        } catch (CancelledException $e) {
            throw new ReceiveTimedOut($timeout ?? 0.0, $e);
        } catch (Throwable) {
            return null;
        }
    }

    #[\Override]
    public function close(): void
    {
        if ($this->closing) {
            return;
        }

        $this->closing = true;

        try {
            $this->connection->close();
        } catch (Throwable) {
            // Already gone; closing is best effort by contract.
        }
    }

    #[\Override]
    public function isClosed(): bool
    {
        return $this->closing || $this->connection->isClosed();
    }
}
