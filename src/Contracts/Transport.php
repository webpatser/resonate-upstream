<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Contracts;

use Webpatser\ResonateUpstream\Transport\ReceiveTimedOut;
use Webpatser\ResonateUpstream\Transport\TransportClosed;

/**
 * One open, text-framed connection to an upstream socket.
 *
 * Implementations must be safe to use from several fibers at once: one fiber
 * blocked in receive() while another sends or closes.
 */
interface Transport
{
    /**
     * Send one text frame.
     *
     * @throws TransportClosed When the connection is gone.
     */
    public function send(string $frame): void;

    /**
     * Wait for the next text frame.
     *
     * A time-out leaves the connection open; the caller decides whether to
     * close it. Every form of disconnect (close frame, dropped TCP, a close()
     * from another fiber) returns null instead of throwing.
     *
     * @param  float|null  $timeout  Seconds to wait, null to wait indefinitely.
     * @return string|null The frame, or null once the connection is closed.
     *
     * @throws ReceiveTimedOut When no frame arrived within $timeout.
     */
    public function receive(?float $timeout = null): ?string;

    /**
     * Close the connection. Idempotent, never throws, and wakes a fiber
     * blocked in receive() with null. May suspend while the peer answers.
     */
    public function close(): void;

    /**
     * Whether the connection is closed or closing.
     */
    public function isClosed(): bool;
}
