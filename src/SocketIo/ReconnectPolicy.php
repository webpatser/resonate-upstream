<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\SocketIo;

use InvalidArgumentException;

use function Fledge\Async\now;

/**
 * Decides how long to wait before the next connect attempt.
 *
 * Every attempt that does not lead to a lasting connection grows the backoff:
 * a failed connect, a failed handshake, a connection that ends within
 * $resetAfter seconds of its handshake, and a connection the server ends
 * with a Socket.IO disconnect (`41`) or connect error (`44`). Only a
 * connection that stayed up for $resetAfter seconds and was not ended by the
 * server starts the backoff over. A refused websocket upgrade (a 4xx other
 * than 408 and 429) waits $refusedDelay seconds instead.
 *
 * A server that accepts every connection and then ends it at once would
 * otherwise be met every `max` seconds forever, each time with a fresh
 * connect for the application to sync on. So after
 * {@see self::SHORT_SESSION_LIMIT} connections in a row that completed their
 * handshake but did not last, the policy also waits $refusedDelay seconds.
 *
 * @internal
 */
final class ReconnectPolicy
{
    /**
     * Connections in a row that did not last before waiting the refusal delay.
     */
    public const int SHORT_SESSION_LIMIT = 5;

    private readonly Backoff $backoff;

    private ?float $establishedAt = null;

    private int $shortSessions = 0;

    private bool $coolingDown = false;

    /**
     * @param  float  $min  Seconds before the first retry.
     * @param  float  $max  Upper bound for the growing delay.
     * @param  float  $resetAfter  Seconds a connection must stay up before the backoff starts over.
     * @param  float  $refusedDelay  Seconds to wait after a refused websocket upgrade.
     *
     * @throws InvalidArgumentException When a bound is unusable.
     */
    public function __construct(
        float $min = 5.0,
        float $max = 20.0,
        private readonly float $resetAfter = 30.0,
        private readonly float $refusedDelay = 600.0,
    ) {
        if ($resetAfter < 0) {
            throw new InvalidArgumentException('The reset time must not be negative.');
        }

        if ($refusedDelay <= 0) {
            throw new InvalidArgumentException('The delay after a refusal must be positive.');
        }

        $this->backoff = new Backoff($min, $max);
    }

    /**
     * The connection is up and completed its handshake.
     */
    public function established(): void
    {
        $this->establishedAt = now();
    }

    /**
     * The delay after a connection or an attempt ended.
     *
     * @param  bool  $endedByServer  The server ended the connection on purpose (`41` or `44`).
     */
    public function afterSession(bool $endedByServer = false): float
    {
        $establishedAt = $this->establishedAt;
        $this->establishedAt = null;
        $this->coolingDown = false;

        if ($establishedAt !== null) {
            if (! $endedByServer && now() - $establishedAt >= $this->resetAfter) {
                $this->backoff->reset();
                $this->shortSessions = 0;
            } elseif (++$this->shortSessions >= self::SHORT_SESSION_LIMIT) {
                $this->shortSessions = 0;
                $this->coolingDown = true;

                return $this->refusedDelay;
            }
        }

        return $this->backoff->next();
    }

    /**
     * Whether the latest delay from afterSession() is the long wait after
     * too many connections in a row that did not last.
     */
    public function coolingDown(): bool
    {
        return $this->coolingDown;
    }

    /**
     * Seconds a connection must stay up before it counts as lasting.
     */
    public function resetAfter(): float
    {
        return $this->resetAfter;
    }

    /**
     * The delay after the server refused the websocket upgrade for good.
     */
    public function afterRefusal(): float
    {
        $this->establishedAt = null;
        $this->coolingDown = false;

        return $this->refusedDelay;
    }
}
