<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Events;

use Carbon\CarbonImmutable;

/**
 * Time for a full sync of an upstream source, fired in a queue worker by the
 * dispatch outlet.
 *
 * It comes after every (re)connect ({@see self::CONNECTED}): messages sent
 * while the connection was down are lost. It also comes once the dispatch
 * outlet works again after it dropped or failed to queue messages
 * ({@see self::RECOVERED}), while the connection itself stayed up.
 */
final readonly class UpstreamConnected
{
    /**
     * The source connected or reconnected.
     */
    public const string CONNECTED = 'connected';

    /**
     * The connection stayed up, but the dispatch outlet lost messages.
     */
    public const string RECOVERED = 'recovered';

    /**
     * @param  string  $source  The source name from `resonate-upstream.sources`.
     * @param  CarbonImmutable  $connectedAt  When the Resonate server completed the connect; for `recovered`, when it queued this event.
     * @param  self::CONNECTED|self::RECOVERED  $reason  Why the application should sync.
     */
    public function __construct(
        public string $source,
        public CarbonImmutable $connectedAt,
        public string $reason = self::CONNECTED,
    ) {}

    /**
     * Whether this follows lost messages on a connection that stayed up.
     */
    public function isRecovery(): bool
    {
        return $this->reason === self::RECOVERED;
    }
}
