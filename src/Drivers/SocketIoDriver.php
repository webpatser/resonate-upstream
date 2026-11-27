<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Drivers;

use Closure;
use Webpatser\ResonateUpstream\Contracts\UpstreamDriver;
use Webpatser\ResonateUpstream\SocketIo\Client;

/**
 * Socket.IO v4 source on top of {@see Client}.
 *
 * The message callback gets the event's arguments as they arrived, plus a
 * payload for convenience: the only argument when there is exactly one,
 * otherwise the list of all of them (empty for none).
 *
 * @internal
 */
final class SocketIoDriver implements UpstreamDriver
{
    public function __construct(private readonly Client $client) {}

    /**
     * The payload for a list of event arguments.
     *
     * @param  list<mixed>  $arguments
     */
    public static function payload(array $arguments): mixed
    {
        return count($arguments) === 1 ? $arguments[0] : $arguments;
    }

    public function client(): Client
    {
        return $this->client;
    }

    #[\Override]
    public function onMessage(Closure $callback): void
    {
        $this->client->onMessage(static function (string $event, array $arguments) use ($callback): void {
            $callback($event, self::payload($arguments), $arguments);
        });
    }

    #[\Override]
    public function onConnected(Closure $callback): void
    {
        $this->client->onConnected(static function (string $sessionId) use ($callback): void {
            $callback();
        });
    }

    #[\Override]
    public function onDisconnected(Closure $callback): void
    {
        $this->client->onDisconnected($callback);
    }

    #[\Override]
    public function setRooms(array $rooms): void
    {
        $this->client->setRooms($rooms);
    }

    #[\Override]
    public function run(): void
    {
        $this->client->run();
    }

    #[\Override]
    public function stop(): void
    {
        $this->client->stop();
    }

    #[\Override]
    public function isConnected(): bool
    {
        return $this->client->isConnected();
    }

    #[\Override]
    public function isStopped(): bool
    {
        return $this->client->isStopped();
    }
}
