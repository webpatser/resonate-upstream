<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Events;

use Carbon\CarbonImmutable;

/**
 * A message from an upstream source, fired in a queue worker by the dispatch
 * outlet. Never fired inside the Resonate server process.
 */
final readonly class UpstreamMessageReceived
{
    /**
     * @param  string  $source  The source name from `resonate-upstream.sources`.
     * @param  string  $event  The Socket.IO event name, or `message` for a plain websocket.
     * @param  mixed  $payload  A convenience view of $arguments: the only argument when there is exactly one,
     *                          otherwise the whole list. See the README.
     * @param  list<mixed>  $arguments  The arguments exactly as they arrived: every Socket.IO event argument
     *                                  in order, or `[$payload]` for a plain websocket frame.
     * @param  CarbonImmutable  $receivedAt  When the Resonate server read the message.
     */
    public function __construct(
        public string $source,
        public string $event,
        public mixed $payload,
        public array $arguments,
        public CarbonImmutable $receivedAt,
    ) {}
}
