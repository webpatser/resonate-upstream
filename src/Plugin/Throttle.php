<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Plugin;

use function Fledge\Async\now;

/**
 * Lets a repeated log line through at most once per window and key, so a
 * failure that repeats for every message or every check does not flood the
 * log.
 *
 * @internal
 */
final class Throttle
{
    /** @var array<string, float> */
    private array $last = [];

    public function __construct(private readonly float $window = 60.0) {}

    /**
     * Whether the line with this key may be logged now.
     */
    public function allows(string $key): bool
    {
        $now = now();
        $last = $this->last[$key] ?? null;

        if ($last !== null && $now - $last < $this->window) {
            return false;
        }

        $this->last[$key] = $now;

        return true;
    }

    /**
     * Let the next line with this key through again, for example once the
     * failure it reported is over.
     */
    public function forget(string $key): void
    {
        unset($this->last[$key]);
    }
}
