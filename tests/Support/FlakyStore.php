<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Illuminate\Cache\ArrayStore;
use RuntimeException;

/**
 * An array cache store that a test can make unreachable: while $failing,
 * every read and write throws, like a cache server that is down.
 */
final class FlakyStore extends ArrayStore
{
    public static bool $failing = false;

    public static int $failures = 0;

    public static function reset(): void
    {
        self::$failing = false;
        self::$failures = 0;
    }

    public function get($key): mixed
    {
        $this->failIfDown();

        return parent::get($key);
    }

    public function put($key, $value, $seconds): bool
    {
        $this->failIfDown();

        return parent::put($key, $value, $seconds);
    }

    public function forget($key): bool
    {
        $this->failIfDown();

        return parent::forget($key);
    }

    private function failIfDown(): void
    {
        if (self::$failing) {
            self::$failures++;

            throw new RuntimeException('Connection refused [tcp://cache:6379]');
        }
    }
}
