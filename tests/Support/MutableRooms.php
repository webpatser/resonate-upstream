<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use RuntimeException;
use Webpatser\ResonateUpstream\Contracts\RoomResolver;

/**
 * A room resolver whose rooms a test sets, or makes fail.
 */
final class MutableRooms implements RoomResolver
{
    /** @var list<string> */
    public static array $rooms = [];

    public static bool $fail = false;

    public static int $calls = 0;

    /** @var list<string> */
    public static array $sources = [];

    public static function reset(): void
    {
        self::$rooms = [];
        self::$fail = false;
        self::$calls = 0;
        self::$sources = [];
    }

    public function rooms(string $source): array
    {
        self::$calls++;
        self::$sources[] = $source;

        if (self::$fail) {
            throw new RuntimeException('The room resolver failed.');
        }

        return self::$rooms;
    }
}
