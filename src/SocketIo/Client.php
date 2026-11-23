<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\SocketIo;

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
use Webpatser\ResonateUpstream\Transport\ConnectFailed;
use Webpatser\ResonateUpstream\Transport\ReceiveTimedOut;
use Webpatser\ResonateUpstream\Transport\TransportClosed;

use function Fledge\Async\delay;
use function Fledge\Async\now;

/**
 * A long-running Socket.IO v4 client over a text-framed websocket transport.
 *
 * run() connects, completes the handshake (open packet, `40`, `40{sid}`),
 * joins the desired rooms, answers server pings and passes events to the
 * message callback. Nothing arriving for `pingInterval + pingTimeout` closes
 * the connection. Every disconnect leads to a reconnect after a delay from
 * {@see ReconnectPolicy}: the backoff grows from the minimum to the maximum
 * and only starts over once a connection stayed up for `$resetAfter`
 * seconds; a refused upgrade waits `$refusedDelay` seconds. run() returns
 * only after stop(), which may be called from any fiber, and lets no
 * exception escape.
 *
 * Callbacks run in the fiber that called run(); while one runs, no frames are
 * read, so callbacks must not wait for I/O. An exception thrown by a callback
 * is logged and swallowed.
 *
 * @internal
 */
final class Client
{
    private readonly Codec $codec;

    private readonly ReconnectPolicy $reconnect;

    /**
     * The server ended the current connection with `41` or `44`.
     */
    private bool $endedByServer = false;

    private readonly LoggerInterface $logger;

    private readonly DeferredCancellation $stopSignal;

    /** @var Closure(float, Cancellation): void */
    private readonly Closure $sleep;

    /** @var list<string> */
    private array $desiredRooms;

    /** @var list<string> */
    private array $joinedRooms = [];

    /** @var list<string> */
    private readonly array $events;

    /** @var array<string, mixed> */
    private readonly array $auth;

    private ?Transport $transport = null;

    private ?string $sessionId = null;

    private bool $connected = false;

    private bool $running = false;

    private bool $stopped = false;

    /** @var (Closure(string, list<mixed>): void)|null */
    private ?Closure $onMessage = null;

    /** @var (Closure(string): void)|null */
    private ?Closure $onConnected = null;

    /** @var (Closure(string): void)|null */
    private ?Closure $onDisconnected = null;

    /**
     * @param  TransportConnector  $connector  Asked for a fresh transport on every (re)connect.
     * @param  list<string>  $rooms  Rooms to join after every handshake.
     * @param  list<string>  $events  Event names passed to the message callback; empty passes every event.
     * @param  float  $reconnectMin  Seconds before the first reconnect attempt.
     * @param  float  $reconnectMax  Upper bound for the growing reconnect delay.
     * @param  float  $resetAfter  Seconds a connection must stay up before the backoff starts over.
     * @param  float  $refusedDelay  Seconds to wait after the server refused the websocket upgrade (4xx).
     * @param  float  $handshakeTimeout  Seconds from connect until `40{sid}` must have arrived.
     * @param  float  $fallbackWatchdog  Read time-out when the open packet carries no ping settings.
     * @param  string  $joinEvent  Event emitted with a room name to join it.
     * @param  string  $leaveEvent  Event emitted with a room name to leave it.
     * @param  array<string, mixed>  $auth  Payload of the Socket.IO connect packet, empty for none.
     * @param  (Closure(float, Cancellation): void)|null  $sleep  Waits between reconnects; must throw
     *                                                            or return early once the cancellation is requested.
     *
     * @throws InvalidArgumentException When an argument is unusable.
     */
    public function __construct(
        private readonly TransportConnector $connector,
        array $rooms = [],
        array $events = [],
        float $reconnectMin = 5.0,
        float $reconnectMax = 20.0,
        float $resetAfter = 30.0,
        float $refusedDelay = 600.0,
        private readonly float $handshakeTimeout = 10.0,
        private readonly float $fallbackWatchdog = 45.0,
        private readonly string $joinEvent = 'join',
        private readonly string $leaveEvent = 'leave',
        array $auth = [],
        ?LoggerInterface $logger = null,
        ?Closure $sleep = null,
    ) {
        if ($handshakeTimeout <= 0 || $fallbackWatchdog <= 0) {
            throw new InvalidArgumentException('The handshake time-out and the fallback watchdog must be positive.');
        }

        if ($joinEvent === '' || $leaveEvent === '') {
            throw new InvalidArgumentException('The join and leave event names must not be empty.');
        }

        $this->reconnect = new ReconnectPolicy($reconnectMin, $reconnectMax, $resetAfter, $refusedDelay);
        $this->desiredRooms = self::names($rooms, 'room', strict: true);
        $this->events = self::names($events, 'event', strict: true);
        $this->auth = $auth;
        $this->codec = new Codec;
        $this->logger = $logger ?? new NullLogger;
        $this->stopSignal = new DeferredCancellation;
        $this->sleep = $sleep ?? static function (float $seconds, Cancellation $cancellation): void {
            delay($seconds, true, $cancellation);
        };
    }

    /**
     * Called with the event name and its arguments for every passing event.
     *
     * @param  Closure(string, list<mixed>): void  $callback
     */
    public function onMessage(Closure $callback): self
    {
        $this->onMessage = $callback;

        return $this;
    }

    /**
     * Called with the Socket.IO session id after every successful handshake,
     * once the rooms have been joined.
     *
     * @param  Closure(string): void  $callback
     */
    public function onConnected(Closure $callback): self
    {
        $this->onConnected = $callback;

        return $this;
    }

    /**
     * Called with a reason when a connection that completed its handshake ends.
     *
     * @param  Closure(string): void  $callback
     */
    public function onDisconnected(Closure $callback): self
    {
        $this->onDisconnected = $callback;

        return $this;
    }

    /**
     * Replace the desired room set. While connected, leaves and joins the
     * difference right away; otherwise the set is joined after the next
     * handshake. Safe to call from another fiber. Empty or non-string names
     * are dropped.
     *
     * @param  list<string>  $rooms
     */
    public function setRooms(array $rooms): void
    {
        $this->desiredRooms = self::names($rooms, 'room', strict: false);

        $transport = $this->transport;

        if (! $this->connected || $transport === null) {
            return;
        }

        try {
            $this->syncRooms($transport);
        } catch (Throwable $e) {
            $this->logger->warning('Socket.IO room update failed: '.$e->getMessage());
        }
    }

    /**
     * @return list<string>
     */
    public function rooms(): array
    {
        return $this->desiredRooms;
    }

    /**
     * Rooms joined on the current connection; empty while disconnected.
     *
     * @return list<string>
     */
    public function joinedRooms(): array
    {
        return $this->joinedRooms;
    }

    public function isConnected(): bool
    {
        return $this->connected;
    }

    public function isRunning(): bool
    {
        return $this->running;
    }

    public function isStopped(): bool
    {
        return $this->stopped;
    }

    public function sessionId(): ?string
    {
        return $this->sessionId;
    }

    /**
     * Connect and keep reconnecting until stop() is called.
     *
     * Returns at once when already running or stopped. Never throws.
     */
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
                    $this->logger->error('Socket.IO session failed: '.$e->getMessage(), ['exception' => $e]);
                    $delay = $this->reconnect->afterSession();
                }

                if ($this->stopped) {
                    break;
                }

                $this->pause($delay);
            }
        } catch (Throwable $e) {
            $this->logger->error('Socket.IO client stopped unexpectedly: '.$e->getMessage(), ['exception' => $e]);
        } finally {
            $this->running = false;
        }
    }

    /**
     * Stop for good: cancels a connect or backoff in progress and closes the
     * connection, which makes run() return. Safe to call from any fiber and
     * more than once. Closing may suspend the caller while the peer answers.
     */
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
        $this->endedByServer = false;

        try {
            $transport = $this->connector->connect($this->stopSignal->getCancellation());
        } catch (Throwable $e) {
            if ($this->stopped) {
                return 0.0;
            }

            if ($e instanceof ConnectFailed && $e->isRefusal()) {
                $delay = $this->reconnect->afterRefusal();
                $this->logger->error(sprintf(
                    'Socket.IO upstream refused the websocket upgrade with HTTP %d; trying again in %d s. Check the url and the headers.',
                    (int) $e->status,
                    (int) $delay,
                ));

                return $delay;
            }

            $this->logger->warning('Socket.IO connect failed: '.$e->getMessage());

            return $this->reconnect->afterSession();
        }

        if ($this->stopped) {
            $transport->close();

            return 0.0;
        }

        $this->transport = $transport;

        try {
            $reason = $this->converse($transport);
        } catch (ReceiveTimedOut $e) {
            $reason = $this->connected
                ? sprintf('nothing received within %.1f s', $e->timeout)
                : 'handshake timed out';
        } catch (TransportClosed) {
            $reason = 'connection closed while sending';
        } catch (Throwable $e) {
            $reason = 'unexpected error: '.$e->getMessage();
            $this->logger->error('Socket.IO connection failed: '.$e->getMessage(), ['exception' => $e]);
        }

        $wasConnected = $this->connected;

        $this->connected = false;
        $this->sessionId = null;
        $this->joinedRooms = [];
        $this->transport = null;

        try {
            $transport->close();
        } catch (Throwable) {
            // Closing is best effort.
        }

        if ($this->isStopped()) {
            $reason = 'stopped';
        } else {
            $this->logger->info('Socket.IO disconnected: '.$reason);
        }

        if ($wasConnected && $this->onDisconnected !== null) {
            $callback = $this->onDisconnected;
            $this->invoke('disconnected', static fn () => $callback($reason));
        }

        $delay = $this->reconnect->afterSession($this->endedByServer);

        if ($this->reconnect->coolingDown()) {
            $this->logger->error(sprintf(
                'Socket.IO connections ended within %d s %d times in a row; waiting %d s before the next attempt.',
                (int) $this->reconnect->resetAfter(),
                ReconnectPolicy::SHORT_SESSION_LIMIT,
                (int) $delay,
            ));
        }

        return $delay;
    }

    /**
     * Handshake, then read until the connection ends.
     *
     * @return string Why the connection ended.
     *
     * @throws ReceiveTimedOut
     * @throws TransportClosed
     * @throws JsonException
     */
    private function converse(Transport $transport): string
    {
        $deadline = now() + $this->handshakeTimeout;

        $frame = $transport->receive($this->handshakeTimeout);

        if ($frame === null) {
            return 'closed before the open packet';
        }

        $open = $this->codec->decode($frame);

        if ($open->type !== PacketType::Open) {
            return 'expected an open packet, got '.$this->describe($frame);
        }

        $watchdog = $this->watchdog($open);

        $transport->send($this->codec->encode(Packet::connect($this->auth)));

        while (true) {
            $remaining = $deadline - now();

            if ($remaining <= 0) {
                throw new ReceiveTimedOut($this->handshakeTimeout);
            }

            $frame = $transport->receive($remaining);

            if ($frame === null) {
                return 'closed during the handshake';
            }

            $packet = $this->codec->decode($frame);

            if ($packet->type === PacketType::Ping) {
                $transport->send($this->codec->encode(Packet::pong()));

                continue;
            }

            if ($packet->namespace !== '/') {
                continue;
            }

            if ($packet->type === PacketType::Connect) {
                break;
            }

            if ($packet->type === PacketType::ConnectError) {
                $this->logger->warning('Socket.IO connect refused: '.$this->describe($frame));

                return 'connect refused';
            }

            if ($packet->type === PacketType::Close || $packet->type === PacketType::Disconnect) {
                return 'closed during the handshake';
            }
        }

        $sid = $packet->data['sid'] ?? null;

        $sessionId = is_string($sid) ? $sid : '';

        $this->sessionId = $sessionId;
        $this->connected = true;
        $this->reconnect->established();

        $this->syncRooms($transport);

        if ($this->onConnected !== null) {
            $callback = $this->onConnected;
            $this->invoke('connected', static fn () => $callback($sessionId));
        }

        while (! $this->stopped) {
            $frame = $transport->receive($watchdog);

            if ($frame === null) {
                return 'connection closed';
            }

            $packet = $this->codec->decode($frame);

            switch ($packet->type) {
                case PacketType::Ping:
                    $transport->send($this->codec->encode(Packet::pong()));
                    break;

                case PacketType::Event:
                    $this->deliver($packet);
                    break;

                case PacketType::Close:
                    return 'server closed the session';

                case PacketType::Disconnect:
                case PacketType::ConnectError:
                    if ($packet->namespace === '/') {
                        $this->endedByServer = true;

                        return 'server disconnected the client';
                    }
                    break;

                case PacketType::Invalid:
                    $this->logger->debug(sprintf('Socket.IO frame ignored (%s): %s', $packet->reason, $this->describe($frame)));
                    break;

                default:
                    break;
            }
        }

        return 'stopped';
    }

    /**
     * Leave rooms no longer desired, join the new ones.
     *
     * The joined set is updated before sending, so a concurrent call from
     * another fiber computes its difference against the same state.
     *
     * @throws TransportClosed
     */
    private function syncRooms(Transport $transport): void
    {
        $leave = array_values(array_diff($this->joinedRooms, $this->desiredRooms));
        $join = array_values(array_diff($this->desiredRooms, $this->joinedRooms));

        $this->joinedRooms = $this->desiredRooms;

        foreach ($leave as $room) {
            $this->emitRoom($transport, $this->leaveEvent, $room);
        }

        foreach ($join as $room) {
            $this->emitRoom($transport, $this->joinEvent, $room);
        }
    }

    /**
     * @throws TransportClosed
     */
    private function emitRoom(Transport $transport, string $event, string $room): void
    {
        try {
            $frame = $this->codec->encode(Packet::event($event, [$room]));
        } catch (JsonException $e) {
            $this->logger->warning(sprintf('Socket.IO room [%s] skipped: %s', $room, $e->getMessage()));

            return;
        }

        $transport->send($frame);
    }

    private function deliver(Packet $packet): void
    {
        $callback = $this->onMessage;
        $event = $packet->event;

        if ($callback === null || $event === null || $packet->namespace !== '/') {
            return;
        }

        if ($this->events !== [] && ! in_array($event, $this->events, true)) {
            return;
        }

        $arguments = $packet->arguments;

        $this->invoke('message', static fn () => $callback($event, $arguments));
    }

    /**
     * Sleep between reconnects; stop() cuts it short.
     */
    private function pause(float $seconds): void
    {
        try {
            ($this->sleep)($seconds, $this->stopSignal->getCancellation());
        } catch (CancelledException) {
            // Stopped during the backoff.
        } catch (Throwable $e) {
            $this->logger->error('Socket.IO backoff failed: '.$e->getMessage(), ['exception' => $e]);
        }
    }

    /**
     * Read time-out from the open packet: pingInterval + pingTimeout.
     */
    private function watchdog(Packet $open): float
    {
        $interval = $open->data['pingInterval'] ?? null;
        $timeout = $open->data['pingTimeout'] ?? null;

        if (! is_int($interval) && ! is_float($interval)) {
            return $this->fallbackWatchdog;
        }

        if (! is_int($timeout) && ! is_float($timeout)) {
            return $this->fallbackWatchdog;
        }

        $total = ((float) $interval + (float) $timeout) / 1000;

        return $total > 0 ? $total : $this->fallbackWatchdog;
    }

    /**
     * @param  Closure(): void  $call
     */
    private function invoke(string $name, Closure $call): void
    {
        try {
            $call();
        } catch (Throwable $e) {
            $this->logger->error(sprintf('Socket.IO %s callback failed: %s', $name, $e->getMessage()), ['exception' => $e]);
        }
    }

    private function describe(string $frame): string
    {
        return strlen($frame) > 120 ? substr($frame, 0, 120).'...' : $frame;
    }

    /**
     * Unique, non-empty names in their original order.
     *
     * @param  array<mixed>  $names
     * @return list<string>
     *
     * @throws InvalidArgumentException When strict and a name is not a non-empty string.
     */
    private static function names(array $names, string $kind, bool $strict): array
    {
        $unique = [];

        foreach ($names as $name) {
            if (! is_string($name) || $name === '') {
                if ($strict) {
                    throw new InvalidArgumentException(sprintf('Every %s name must be a non-empty string.', $kind));
                }

                continue;
            }

            if (! in_array($name, $unique, true)) {
                $unique[] = $name;
            }
        }

        return $unique;
    }
}
