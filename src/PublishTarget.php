<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream;

/**
 * Where the publish outlet of a source broadcasts on the Resonate server.
 *
 * @internal
 */
final readonly class PublishTarget
{
    /**
     * @param  string  $channel  Channel name, for example `private-upstream.prices`.
     * @param  string  $event  Event name the clients listen for.
     * @param  string|null  $app  Resonate app id; null for the only configured app.
     */
    public function __construct(
        public string $channel,
        public string $event = 'upstream.message',
        public ?string $app = null,
    ) {}
}
