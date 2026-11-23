<?php

declare(strict_types=1);

use Webpatser\ResonateUpstream\Plugin\Jitter;

it('spreads an interval by at most the given share either way', function (): void {
    expect(new Jitter(0.1, static fn (): float => 0.0)->apply(5.0))->toEqualWithDelta(4.5, 1e-9)
        ->and(new Jitter(0.1, static fn (): float => 0.5)->apply(5.0))->toEqualWithDelta(5.0, 1e-9)
        ->and(new Jitter(0.1, static fn (): float => 1.0)->apply(5.0))->toEqualWithDelta(5.5, 1e-9)
        ->and(new Jitter(0.1, static fn (): float => 7.0)->apply(5.0))->toEqualWithDelta(5.5, 1e-9);
});

it('varies the interval with the default random source and stays within 10 percent', function (): void {
    $jitter = new Jitter;
    $samples = array_map(static fn (): float => $jitter->apply(5.0), range(1, 200));

    expect(min($samples))->toBeGreaterThanOrEqual(4.5)
        ->and(max($samples))->toBeLessThanOrEqual(5.5)
        ->and(count(array_unique(array_map(static fn (float $sample): string => sprintf('%.6f', $sample), $samples))))->toBeGreaterThan(1);
});
