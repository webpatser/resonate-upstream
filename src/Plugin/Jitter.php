<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Plugin;

use Closure;

/**
 * Spreads an interval by a random share either way, so two processes that
 * check the same record never stay in the same phase for long.
 *
 * @internal
 */
final readonly class Jitter
{
    /**
     * @param  float  $spread  Share of the interval added or taken off at most; 0.1 is plus or minus 10 percent.
     * @param  (Closure(): float)|null  $random  Returns a number from 0 to 1; null uses mt_rand().
     */
    public function __construct(
        private float $spread = 0.1,
        private ?Closure $random = null,
    ) {}

    /**
     * The interval, spread by up to $spread of itself either way.
     */
    public function apply(float $seconds): float
    {
        $random = $this->random !== null ? ($this->random)() : mt_rand() / mt_getrandmax();
        $random = min(1.0, max(0.0, $random));
        $spread = min(1.0, max(0.0, $this->spread));

        return $seconds * (1.0 - $spread + 2.0 * $spread * $random);
    }
}
