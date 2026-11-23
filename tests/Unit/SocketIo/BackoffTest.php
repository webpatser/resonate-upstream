<?php

declare(strict_types=1);

use Webpatser\ResonateUpstream\SocketIo\Backoff;

it('doubles from the minimum up to the maximum', function (): void {
    $backoff = new Backoff(5.0, 20.0);

    expect([$backoff->next(), $backoff->next(), $backoff->next(), $backoff->next()])
        ->toBe([5.0, 10.0, 20.0, 20.0]);
});

it('starts over at the minimum after a reset', function (): void {
    $backoff = new Backoff(5.0, 20.0);
    $backoff->next();
    $backoff->next();

    $backoff->reset();

    expect($backoff->next())->toBe(5.0);
});

it('rejects unusable bounds', function (float $min, float $max, float $factor): void {
    new Backoff($min, $max, $factor);
})->with([
    'zero minimum' => [0.0, 20.0, 2.0],
    'maximum below minimum' => [5.0, 1.0, 2.0],
    'shrinking factor' => [5.0, 20.0, 0.5],
])->throws(InvalidArgumentException::class);
