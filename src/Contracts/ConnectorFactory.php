<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Contracts;

use Webpatser\ResonateUpstream\Testing\FakeConnectorFactory;
use Webpatser\ResonateUpstream\Transport\ConnectionSpec;

/**
 * Builds the transport connector of a source.
 *
 * Bound to the Fledge websocket implementation; tests bind
 * {@see FakeConnectorFactory} instead. An implementation of your own only
 * depends on public types.
 */
interface ConnectorFactory
{
    public function connector(ConnectionSpec $connection): TransportConnector;
}
