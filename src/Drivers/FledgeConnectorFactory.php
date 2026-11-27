<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Drivers;

use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;
use Webpatser\ResonateUpstream\Contracts\TransportConnector;
use Webpatser\ResonateUpstream\Transport\ConnectionSpec;
use Webpatser\ResonateUpstream\Transport\FledgeConnector;

/**
 * Connects sources over Fledge websockets, sending the configured headers.
 *
 * A plain websocket source asks for Fledge's websocket pings
 * (`ping_interval`), so a half-open connection ends in finite time. A
 * Socket.IO source does not: its own `pingInterval + pingTimeout` watchdog
 * does that job.
 *
 * @internal
 */
final class FledgeConnectorFactory implements ConnectorFactory
{
    #[\Override]
    public function connector(ConnectionSpec $connection): TransportConnector
    {
        return new FledgeConnector(
            $connection->url,
            $connection->headers,
            $connection->connectTimeout,
            pingInterval: $connection->pingInterval,
        );
    }
}
