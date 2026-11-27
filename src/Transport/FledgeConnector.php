<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Transport;

use Fledge\Async\Cancellation;
use Fledge\Async\CompositeCancellation;
use Fledge\Async\DeferredCancellation;
use Fledge\Async\TimeoutCancellation;
use Fledge\Async\WebSocket\Client\Rfc6455ConnectionFactory;
use Fledge\Async\WebSocket\Client\Rfc6455Connector;
use Fledge\Async\WebSocket\Client\WebsocketConnectException;
use Fledge\Async\WebSocket\Client\WebsocketConnector;
use Fledge\Async\WebSocket\Client\WebsocketHandshake;
use Fledge\Async\WebSocket\PeriodicHeartbeatQueue;
use InvalidArgumentException;
use Throwable;
use Webpatser\ResonateUpstream\Contracts\Transport;
use Webpatser\ResonateUpstream\Contracts\TransportConnector;

use function Fledge\Async\WebSocket\Client\websocketConnector;

/**
 * Opens Fledge websocket connections to one URL with fixed request headers.
 *
 * The headers are sent on every connect. Pass a User-Agent: without one,
 * Fledge identifies itself as its own HTTP client.
 *
 * With a ping interval, Fledge sends a websocket ping after that many silent
 * seconds and closes the connection once more than
 * {@see self::MAX_UNANSWERED_PINGS} pings in a row went unanswered, so at the
 * check after the third one. A half-open connection therefore ends after
 * about four ping intervals plus Fledge's close period (3 s). Without one,
 * only the reader's own time-out notices a half-open connection.
 *
 * @internal
 */
final class FledgeConnector implements TransportConnector
{
    /**
     * Unanswered pings Fledge still tolerates; one more closes the connection.
     */
    public const int MAX_UNANSWERED_PINGS = 2;

    private readonly WebsocketHandshake $handshake;

    private ?WebsocketConnector $heartbeatConnector = null;

    /**
     * @param  string  $url  A ws:// or wss:// URL.
     * @param  array<string, string|list<string>>  $headers  Request headers for the upgrade.
     * @param  float  $connectTimeout  Seconds for TCP, TLS and the upgrade together.
     * @param  int|null  $pingInterval  Seconds of silence before Fledge pings; null sends no pings.
     * @param  WebsocketConnector|null  $connector  Replaces the Fledge connector; the ping interval then does not apply.
     *
     * @throws InvalidArgumentException When the URL, a time-out or the ping interval is unusable.
     */
    public function __construct(
        string $url,
        array $headers = [],
        private readonly float $connectTimeout = 15.0,
        private readonly ?WebsocketConnector $connector = null,
        private readonly ?int $pingInterval = null,
    ) {
        if ($connectTimeout <= 0) {
            throw new InvalidArgumentException('The connect time-out must be positive.');
        }

        if ($pingInterval !== null && $pingInterval <= 0) {
            throw new InvalidArgumentException('The ping interval must be positive or null.');
        }

        $scheme = strtolower((string) parse_url($url, PHP_URL_SCHEME));

        if (! in_array($scheme, ['ws', 'wss'], true)) {
            throw new InvalidArgumentException("The upstream URL must use ws:// or wss://, got [{$url}].");
        }

        $filtered = [];

        foreach ($headers as $name => $value) {
            if ($name !== '') {
                $filtered[$name] = $value;
            }
        }

        $this->handshake = new WebsocketHandshake($url, $filtered)
            ->withTcpConnectTimeout($connectTimeout)
            ->withTlsHandshakeTimeout($connectTimeout);
    }

    /**
     * Seconds of silence before Fledge pings; null when it never pings.
     */
    public function pingInterval(): ?int
    {
        return $this->connector === null ? $this->pingInterval : null;
    }

    /**
     * The long-lived $cancellation is not handed to Fledge itself: a local one
     * follows it and the subscription is dropped when connect() returns, so
     * nothing Fledge keeps a reference to can pile up subscriptions on it
     * across reconnects.
     */
    #[\Override]
    public function connect(?Cancellation $cancellation = null): Transport
    {
        if ($cancellation?->isRequested() === true) {
            throw new ConnectFailed('The connect was cancelled.');
        }

        $local = new DeferredCancellation;
        $subscription = $cancellation?->subscribe(static function () use ($local): void {
            $local->cancel();
        });

        $combined = new CompositeCancellation(
            new TimeoutCancellation($this->connectTimeout, 'Websocket connect timed out'),
            $local->getCancellation(),
        );

        try {
            $connection = $this->websocketConnector()->connect($this->handshake, $combined);
        } catch (WebsocketConnectException $e) {
            $status = $e->getResponse()->getStatus();

            throw new ConnectFailed(sprintf('The upstream refused the websocket upgrade with HTTP %d.', $status), $status, $e);
        } catch (Throwable $e) {
            throw new ConnectFailed('Could not open the websocket connection: '.$e->getMessage(), null, $e);
        } finally {
            if ($cancellation !== null && $subscription !== null) {
                $cancellation->unsubscribe($subscription);
            }
        }

        return new FledgeTransport($connection);
    }

    private function websocketConnector(): WebsocketConnector
    {
        if ($this->connector !== null) {
            return $this->connector;
        }

        if ($this->pingInterval === null) {
            return websocketConnector();
        }

        return $this->heartbeatConnector ??= new Rfc6455Connector(new Rfc6455ConnectionFactory(
            heartbeatQueue: new PeriodicHeartbeatQueue(self::MAX_UNANSWERED_PINGS, max(1, $this->pingInterval)),
        ));
    }
}
