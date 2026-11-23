<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Transport;

use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;

/**
 * What a {@see ConnectorFactory} needs
 * to build the transport connector of one source.
 */
final readonly class ConnectionSpec
{
    /**
     * @param  string  $source  The source name from `resonate-upstream.sources`.
     * @param  string  $url  The ws:// or wss:// url to connect to; for Socket.IO it carries the Engine.IO query.
     * @param  array<string, string|list<string>>  $headers  Request headers sent on every connect.
     * @param  float  $connectTimeout  Seconds for TCP, TLS and the websocket upgrade together.
     * @param  int|null  $pingInterval  Seconds of silence before a websocket ping; null sends none (Socket.IO has its own watchdog).
     */
    public function __construct(
        public string $source,
        public string $url,
        public array $headers = [],
        public float $connectTimeout = 15.0,
        public ?int $pingInterval = null,
    ) {}
}
