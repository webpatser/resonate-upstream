<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\SocketIo;

use InvalidArgumentException;

/**
 * Exponential reconnect delay: min, min * factor, ... capped at max.
 *
 * @internal
 */
final class Backoff
{
    private float $current;

    /**
     * @throws InvalidArgumentException When the bounds are unusable.
     */
    public function __construct(
        private readonly float $min,
        private readonly float $max,
        private readonly float $factor = 2.0,
    ) {
        if ($min <= 0) {
            throw new InvalidArgumentException('The minimum reconnect delay must be positive.');
        }

        if ($max < $min) {
            throw new InvalidArgumentException('The maximum reconnect delay must not be below the minimum.');
        }

        if ($factor < 1) {
            throw new InvalidArgumentException('The backoff factor must be at least 1.');
        }

        $this->current = $min;
    }

    /**
     * The delay to wait now; the one after it grows.
     */
    public function next(): float
    {
        $delay = $this->current;
        $this->current = min($this->max, $this->current * $this->factor);

        return $delay;
    }

    /**
     * Start over at the minimum, after a lasting connection.
     */
    public function reset(): void
    {
        $this->current = $this->min;
    }
}
