<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Plugin;

use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Stringable;

/**
 * Prefixes every log line with the package and the source name.
 *
 * @internal
 */
final class SourceLogger extends AbstractLogger
{
    public function __construct(
        private readonly LoggerInterface $logger,
        private readonly string $source,
    ) {}

    /**
     * @param  array<mixed>  $context
     */
    #[\Override]
    public function log($level, string|Stringable $message, array $context = []): void
    {
        $this->logger->log($level, sprintf('resonate-upstream [%s]: %s', $this->source, $message), $context);
    }
}
