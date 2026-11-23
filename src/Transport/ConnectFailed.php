<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Transport;

use Throwable;

/**
 * A connection could not be opened, or the attempt was cancelled.
 *
 * When the server answered the websocket upgrade with an HTTP status other
 * than 101, $status holds it. Fakes may throw this to script a failure.
 */
final class ConnectFailed extends TransportException
{
    /**
     * @param  int|null  $status  The HTTP status of a refused upgrade; null when no response arrived.
     */
    public function __construct(
        string $message = '',
        public readonly ?int $status = null,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, 0, $previous);
    }

    /**
     * Whether retrying soon is pointless: the server answered the upgrade with
     * a 4xx status other than 408 (time-out) and 429 (rate limit), for example
     * 401, 403 or 404.
     */
    public function isRefusal(): bool
    {
        return $this->status !== null
            && $this->status >= 400
            && $this->status < 500
            && $this->status !== 408
            && $this->status !== 429;
    }
}
