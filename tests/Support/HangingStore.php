<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Fledge\Async\DeferredFuture;
use Illuminate\Cache\ArrayStore;

/**
 * An array cache store that a test can make hang: while $hanging, every
 * read and write suspends until release(), like a half-open Redis link
 * without a read time-out.
 */
final class HangingStore extends ArrayStore
{
    public static bool $hanging = false;

    /**
     * Calls suspended right now.
     */
    public static int $waiting = 0;

    /**
     * Calls that ever hung.
     */
    public static int $hung = 0;

    /** @var DeferredFuture<null>|null */
    private static ?DeferredFuture $gate = null;

    public static function reset(): void
    {
        self::$hanging = false;
        self::$waiting = 0;
        self::$hung = 0;
        self::$gate = null;
    }

    /**
     * Stop hanging and let every suspended call through.
     */
    public static function release(): void
    {
        self::$hanging = false;
        $gate = self::$gate;
        self::$gate = null;

        if ($gate !== null && ! $gate->isComplete()) {
            $gate->complete();
        }
    }

    public function get($key): mixed
    {
        $this->hangIfAsked();

        return parent::get($key);
    }

    public function put($key, $value, $seconds): bool
    {
        $this->hangIfAsked();

        return parent::put($key, $value, $seconds);
    }

    public function forget($key): bool
    {
        $this->hangIfAsked();

        return parent::forget($key);
    }

    private function hangIfAsked(): void
    {
        if (! self::$hanging) {
            return;
        }

        self::$hung++;
        self::$waiting++;

        try {
            (self::$gate ??= new DeferredFuture)->getFuture()->await();
        } finally {
            self::$waiting--;
        }
    }
}
