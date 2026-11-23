<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Exceptions;

use InvalidArgumentException;

/**
 * A source in `resonate-upstream.sources` cannot be used as configured.
 *
 * @internal
 */
final class InvalidSource extends InvalidArgumentException
{
    public static function because(string $source, string $reason): self
    {
        return new self(sprintf('Upstream source [%s] is invalid: %s', $source, $reason));
    }
}
