<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Monolog\Handler\TestHandler;
use Monolog\Logger;

/**
 * A `custom` log channel whose records a test can read from $handler.
 */
final class CapturingLogChannel
{
    public static ?TestHandler $handler = null;

    /**
     * @param  array<string, mixed>  $config
     */
    public function __invoke(array $config): Logger
    {
        return new Logger('capturing', [self::$handler ??= new TestHandler]);
    }

    /**
     * @return list<string>
     */
    public static function messages(): array
    {
        return array_values(array_map(static fn ($record): string => $record->message, self::$handler?->getRecords() ?? []));
    }
}
