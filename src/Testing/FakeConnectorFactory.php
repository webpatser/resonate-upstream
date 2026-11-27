<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Testing;

use LogicException;
use Throwable;
use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;
use Webpatser\ResonateUpstream\Contracts\TransportConnector;
use Webpatser\ResonateUpstream\Transport\ConnectionSpec;

/**
 * Hands each source its scripted connector instead of a network one.
 *
 * Bind it in a test with `$app->instance(ConnectorFactory::class, $factory)`.
 * A source without a scripted connector gets one that never connects; a
 * source scripted with a Throwable makes building its driver fail.
 */
final class FakeConnectorFactory implements ConnectorFactory
{
    /** @var array<string, TransportConnector|Throwable> */
    private array $connectors = [];

    /** @var list<ConnectionSpec> */
    private array $requested = [];

    /**
     * @param  array<string, TransportConnector|Throwable>  $connectors  Keyed by source name.
     */
    public function __construct(array $connectors = [])
    {
        foreach ($connectors as $source => $connector) {
            $this->for($source, $connector);
        }
    }

    public function for(string $source, TransportConnector|Throwable $connector): self
    {
        $this->connectors[$source] = $connector;

        return $this;
    }

    /**
     * @throws Throwable The failure scripted for the source.
     */
    #[\Override]
    public function connector(ConnectionSpec $connection): TransportConnector
    {
        $this->requested[] = $connection;

        $connector = $this->connectors[$connection->source] ??= new FakeConnector;

        if ($connector instanceof Throwable) {
            throw $connector;
        }

        return $connector;
    }

    /**
     * The connector handed to a source so far.
     *
     * @throws LogicException When the source never asked for one.
     */
    public function connectorFor(string $source): TransportConnector
    {
        $connector = $this->connectors[$source] ?? null;

        if (! $connector instanceof TransportConnector) {
            throw new LogicException("No connector was handed to source [{$source}].");
        }

        return $connector;
    }

    /**
     * Every connection a connector was asked for, oldest first.
     *
     * @return list<ConnectionSpec>
     */
    public function requested(): array
    {
        return $this->requested;
    }
}
