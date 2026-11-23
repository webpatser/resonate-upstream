<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Psr\Log\AbstractLogger;
use Stringable;

final class RecordingLogger extends AbstractLogger
{
    /** @var list<array{level: string, message: string}> */
    public array $records = [];

    /**
     * @param  array<mixed>  $context
     */
    public function log($level, string|Stringable $message, array $context = []): void
    {
        $this->records[] = ['level' => is_string($level) ? $level : 'unknown', 'message' => (string) $message];
    }

    /**
     * @return list<string>
     */
    public function messages(?string $level = null): array
    {
        $messages = [];

        foreach ($this->records as $record) {
            if ($level === null || $record['level'] === $level) {
                $messages[] = $record['message'];
            }
        }

        return $messages;
    }
}
