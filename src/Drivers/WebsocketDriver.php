<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Drivers;

use Closure;
use Fledge\Async\Cancellation;
use Fledge\Async\CancelledException;
use Fledge\Async\DeferredCancellation;
use InvalidArgumentException;
use JsonException;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use Throwable;
use Webpatser\ResonateUpstream\Contracts\Transport;
use Webpatser\ResonateUpstream\Contracts\TransportConnector;
use Webpatser\ResonateUpstream\Contracts\UpstreamDriver;
use Webpatser\ResonateUpstream\SocketIo\ReconnectPolicy;
use Webpatser\ResonateUpstream\Transport\ConnectFailed;
use Webpatser\ResonateUpstream\Transport\ReceiveTimedOut;

use function Fledge\Async\delay;

/**
 * Plain websocket source: every text frame is one message.
 *
 * A frame that decodes as JSON becomes the payload as decoded; any other
 * frame is passed as `['raw' => $frame]`. Every message carries the event
 * name `message` and the arguments `[$payload]`. Rooms and event filters do
 * not apply. With an idle time-out, a connection that stays silent that long
 * is closed and reconnected. A half-open connection is otherwise noticed by
 * the connector's websocket pings (see `ping_interval`).
 *
 * @internal
 */
final class WebsocketDriver implements UpstreamDriver
{
    public const string EVENT = 'message';

    public const string RAW_KEY = 'raw';

    private readonly ReconnectPolicy $reconnect;

    private readonly LoggerInterface $logger;

    private readonly DeferredCancellation $stopSignal;

    /** @var Closure(float, Cancellation): void */
    private readonly Closure $sleep;

    private ?Transport $transport = null;

    private bool $connected = false;

    private bool $running = false;

    private bool $stopped = false;

    /** @var (Closure(string, mixed, list<mixed>): void)|null */
    private ?Closure $onMessage = null;

    /** @var (Closure(): void)|null */
    private ?Closure $onConnected = null;

    /** @var (Closure(string): void)|null */
    private ?Closure $onDisconnected = null;

    /**
     * @param  float|null  $idleTimeout  Seconds of silence before reconnecting; null waits for the transport to end.
     * @param  float  $resetAfter  Seconds a connection must stay up before the backoff starts over.
     * @param  float  $refusedDelay  Seconds to wait after the server refused the websocket upgrade (4xx).
     * @param  (Closure(float, Cancellation): void)|null  $sleep  Waits between reconnects; must throw
     *                                                            or return early once the cancellation is requested.
     *
     * @throws InvalidArgumentException When an argument is unusable.
     */
    public function __construct(
        private readonly TransportConnector $connector,
        float $reconnectMin = 5.0,
        float $reconnectMax = 20.0,
        private readonly ?float $idleTimeout = null,
        ?LoggerInterface $logger = null,
        ?Closure $sleep = null,
        float $resetAfter = 30.0,
        float $refusedDelay = 600.0,
    ) {
        if ($idleTimeout !== null && $idleTimeout <= 0) {
            throw new InvalidArgumentException('The idle time-out must be positive or null.');
        }

        $this->reconnect = new ReconnectPolicy($reconnectMin, $reconnectMax, $resetAfter, $refusedDelay);
        $this->logger = $logger ?? new NullLogger;
        $this->stopSignal = new DeferredCancellation;
        $this->sleep = $sleep ?? static function (float $seconds, Cancellation $cancellation): void {
            delay($seconds, true, $cancellation);
        };
    }

    /**
     * The payload of one text frame.
     */
    public static function payload(string $frame): mixed
    {
        try {
            return json_decode($frame, true, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            return [self::RAW_KEY => $frame];
        }
    }

    #[\Override]
    public function onMessage(Closure $callback): void
    {
        $this->onMessage = $callback;
    }

    #[\Override]
    public function onConnected(Closure $callback): void
    {
        $this->onConnected = $callback;
    }

    #[\Override]
    public function onDisconnected(Closure $callback): void
    {
        $this->onDisconnected = $callback;
    }

    #[\Override]
    public function setRooms(array $rooms): void
    {
        // A plain websocket has no rooms.
    }

    #[\Override]
    public function isConnected(): bool
    {
        return $this->connected;
    }

    #[\Override]
    public function isStopped(): bool
    {
        return $this->stopped;
    }

    #[\Override]
    public function run(): void
    {
        if ($this->running || $this->stopped) {
            return;
        }

        $this->running = true;

        try {
            while (! $this->stopped) {
                try {
                    $delay = $this->session();
                } catch (Throwable $e) {
                    $this->logger->error('Websocket session failed: '.$e->getMessage(), ['exception' => $e]);
                    $delay = $this->reconnect->afterSession();
                }

                if ($this->stopped) {
                    break;
                }

                $this->pause($delay);
            }
        } catch (Throwable $e) {
            $this->logger->error('Websocket driver stopped unexpectedly: '.$e->getMessage(), ['exception' => $e]);
        } finally {
            $this->running = false;
        }
    }

    #[\Override]
    public function stop(): void
    {
        if ($this->stopped) {
            return;
        }

        $this->stopped = true;
        $this->stopSignal->cancel();

        $transport = $this->transport;

        if ($transport !== null) {
            try {
                $transport->close();
            } catch (Throwable) {
                // Closing is best effort.
            }
        }
    }

    /**
     * One connection from connect to disconnect.
     *
     * @return float Seconds to wait before the next attempt.
     *
     * @phpstan-impure
     */
    private function session(): float
    {
        try {
            $transport = $this->connector->connect($this->stopSignal->getCancellation());
        } catch (Throwable $e) {
            if ($this->stopped) {
                return 0.0;
            }

            if ($e instanceof ConnectFailed && $e->isRefusal()) {
                $delay = $this->reconnect->afterRefusal();
                $this->logger->error(sprintf(
                    'Websocket upstream refused the upgrade with HTTP %d; trying again in %d s. Check the url and the headers.',
                    (int) $e->status,
                    (int) $delay,
                ));

                return $delay;
            }

            $this->logger->warning('Websocket connect failed: '.$e->getMessage());

            return $this->reconnect->afterSession();
        }

        if ($this->stopped) {
            $transport->close();

            return 0.0;
        }

        $this->transport = $transport;
        $this->connected = true;
        $this->reconnect->established();

        $this->invoke('connected', function (): void {
            if ($this->onConnected !== null) {
                ($this->onConnected)();
            }
        });

        try {
            $reason = $this->read($transport);
        } catch (ReceiveTimedOut $e) {
            $reason = sprintf('nothing received within %.1f s', $e->timeout);
        } catch (Throwable $e) {
            $reason = 'unexpected error: '.$e->getMessage();
            $this->logger->error('Websocket connection failed: '.$e->getMessage(), ['exception' => $e]);
        }

        $this->connected = false;
        $this->transport = null;

        try {
            $transport->close();
        } catch (Throwable) {
            // Closing is best effort.
        }

        if ($this->stopped) {
            $reason = 'stopped';
        } else {
            $this->logger->info('Websocket disconnected: '.$reason);
        }

        $this->invoke('disconnected', function () use ($reason): void {
            if ($this->onDisconnected !== null) {
                ($this->onDisconnected)($reason);
            }
        });

        $delay = $this->reconnect->afterSession();

        if ($this->reconnect->coolingDown()) {
            $this->logger->error(sprintf(
                'Websocket connections ended within %d s %d times in a row; waiting %d s before the next attempt.',
                (int) $this->reconnect->resetAfter(),
                ReconnectPolicy::SHORT_SESSION_LIMIT,
                (int) $delay,
            ));
        }

        return $delay;
    }

    /**
     * @return string Why the connection ended.
     *
     * @throws ReceiveTimedOut
     */
    private function read(Transport $transport): string
    {
        while (! $this->stopped) {
            $frame = $transport->receive($this->idleTimeout);

            if ($frame === null) {
                return 'connection closed';
            }

            $callback = $this->onMessage;

            if ($callback === null) {
                continue;
            }

            $payload = self::payload($frame);

            $this->invoke('message', static fn () => $callback(self::EVENT, $payload, [$payload]));
        }

        return 'stopped';
    }

    private function pause(float $seconds): void
    {
        try {
            ($this->sleep)($seconds, $this->stopSignal->getCancellation());
        } catch (CancelledException) {
            // Stopped during the backoff.
        } catch (Throwable $e) {
            $this->logger->error('Websocket backoff failed: '.$e->getMessage(), ['exception' => $e]);
        }
    }

    /**
     * @param  Closure(): void  $call
     */
    private function invoke(string $name, Closure $call): void
    {
        try {
            $call();
        } catch (Throwable $e) {
            $this->logger->error(sprintf('Websocket %s callback failed: %s', $name, $e->getMessage()), ['exception' => $e]);
        }
    }
}
