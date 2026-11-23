<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Transport;

use Throwable;

/**
 * No frame arrived within the time-out. The connection is still open.
 */
final class ReceiveTimedOut extends TransportException
{
    public function __construct(public readonly float $timeout, ?Throwable $previous = null)
    {
        parent::__construct(sprintf('No frame received within %.1f s.', $timeout), 0, $previous);
    }
}
