<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Drivers;

use Psr\Log\LoggerInterface;
use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;
use Webpatser\ResonateUpstream\Contracts\UpstreamDriver;
use Webpatser\ResonateUpstream\SocketIo\Client;
use Webpatser\ResonateUpstream\Source;

/**
 * Builds the driver of a source. Opens no connection, so it is safe to call
 * from a plugin's boot(). A stopped driver cannot be started again; ask for
 * a new one instead.
 *
 * @internal
 */
final class DriverFactory
{
    public function __construct(private readonly ConnectorFactory $connectors) {}

    /**
     * @param  list<string>  $extraRooms  Joined in addition to the source's own rooms.
     */
    public function make(Source $source, LoggerInterface $logger, array $extraRooms = []): UpstreamDriver
    {
        $connector = $this->connectors->connector($source->connectionSpec());

        return match ($source->driver) {
            DriverType::SocketIo => new SocketIoDriver(new Client(
                connector: $connector,
                rooms: array_values(array_unique([...$source->rooms, ...$extraRooms])),
                events: $source->events,
                reconnectMin: $source->reconnectMin,
                reconnectMax: $source->reconnectMax,
                resetAfter: $source->resetAfter,
                refusedDelay: $source->refusedDelay,
                logger: $logger,
            )),
            DriverType::Websocket => new WebsocketDriver(
                connector: $connector,
                reconnectMin: $source->reconnectMin,
                reconnectMax: $source->reconnectMax,
                idleTimeout: $source->idleTimeout,
                logger: $logger,
                resetAfter: $source->resetAfter,
                refusedDelay: $source->refusedDelay,
            ),
        };
    }
}
