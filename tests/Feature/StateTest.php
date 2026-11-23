<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Cache;
use Webpatser\ResonateUpstream\State\Claim;
use Webpatser\ResonateUpstream\State\Ownership;
use Webpatser\ResonateUpstream\State\StateStore;
use Webpatser\ResonateUpstream\UpstreamStatus;

/**
 * A claim of a process with the given rank, renewed now.
 */
function claimOf(string $token, int $rank, bool $connected = false): Claim
{
    return new Claim('alpha', $token, $rank, app(Ownership::class)->now(), $connected);
}

it('ranks a later booted process above an older one, with the token as tiebreak', function (): void {
    expect(claimOf('a', 2)->outranks(claimOf('z', 1)))->toBeTrue()
        ->and(claimOf('z', 1)->outranks(claimOf('a', 2)))->toBeFalse()
        ->and(claimOf('b', 1)->outranks(claimOf('a', 1)))->toBeTrue()
        ->and(claimOf('a', 1)->outranks(claimOf('b', 1)))->toBeFalse();
});

it('ranks by boot time, so a flushed cache cannot make the older process win', function (): void {
    $ownership = app(Ownership::class);
    $old = claimOf('old', 1_000);
    $new = claimOf('new', 2_000);

    $ownership->write($old);
    Cache::flush();
    $ownership->write($new);

    $now = $ownership->now();
    $record = $ownership->current('alpha');

    expect($record?->token)->toBe('new')
        ->and($ownership->mayHold($new, $record, null, $now))->toBeTrue()
        ->and($ownership->mayHold($old, $record, null, $now))->toBeFalse();

    Cache::flush();

    expect($ownership->mayHold($old, null, $new, $now))->toBeFalse()
        ->and($ownership->mayHold($new, $old, null, $now))->toBeTrue();
});

it('lets any process hold the source once the lease of the newer one expired', function (): void {
    $ownership = app(Ownership::class);
    $old = claimOf('old', 1_000);
    $new = claimOf('new', 2_000);

    $ownership->write($new);

    expect($ownership->mayHold($old, $ownership->current('alpha'), $new, $ownership->now()))->toBeFalse();

    $this->travel(41)->seconds();

    expect($ownership->current('alpha'))->toBeNull()
        ->and($ownership->mayHold($old, null, $new, $ownership->now()))->toBeTrue()
        ->and($ownership->mayHold($old, $new, null, $ownership->now()))->toBeTrue();
});

it('releases only its own claim', function (): void {
    $ownership = app(Ownership::class);
    $old = claimOf('old', 1_000);
    $new = claimOf('new', 2_000);

    $ownership->write($new);
    $ownership->release($old);

    expect($ownership->current('alpha')?->token)->toBe('new');

    $ownership->release($new);

    expect($ownership->current('alpha'))->toBeNull();
});

it('reports a source alive while its owner is connected and renews', function (): void {
    $ownership = app(Ownership::class);
    $status = app(UpstreamStatus::class);

    expect(UpstreamStatus::alive('alpha'))->toBeFalse();

    $ownership->write(claimOf('token', 1_000));

    expect(UpstreamStatus::alive('alpha'))->toBeFalse();

    $ownership->write(claimOf('token', 1_000, connected: true));

    expect(UpstreamStatus::alive('alpha'))->toBeTrue()
        ->and($status->lastBeat('alpha'))->not->toBeNull()
        ->and(UpstreamStatus::alive('beta'))->toBeFalse();

    $this->travel(41)->seconds();

    expect(UpstreamStatus::alive('alpha'))->toBeFalse();
});

it('raises the lease to at least two ownership intervals plus one second', function (): void {
    expect(app(StateStore::class)->heartbeatTtl())->toBe(40);

    config()->set('resonate-upstream.ownership.interval', 30);

    expect(app(StateStore::class)->heartbeatTtl())->toBe(61);

    config()->set('resonate-upstream.heartbeat.ttl', 5);
    config()->set('resonate-upstream.ownership.interval', 5);

    expect(app(StateStore::class)->heartbeatTtl())->toBe(11);
});

it('uses the configured cache store and prefix', function (): void {
    config()->set('cache.stores.upstream', ['driver' => 'array']);
    config()->set('resonate-upstream.cache.store', 'upstream');
    config()->set('resonate-upstream.cache.prefix', 'feeds');

    app(Ownership::class)->write(claimOf('token', 7, connected: true));

    expect(Cache::store('upstream')->get('feeds:alpha:owner'))->toMatchArray(['token' => 'token', 'rank' => 7, 'connected' => true])
        ->and(Cache::store('array')->has('resonate-upstream:alpha:owner'))->toBeFalse()
        ->and(UpstreamStatus::alive('alpha'))->toBeTrue();
});

it('fakes the heartbeat for application tests without touching the cache', function (): void {
    app(Ownership::class)->write(claimOf('token', 1_000, connected: true));

    $status = UpstreamStatus::fake(['beta' => true]);
    config()->set('resonate-upstream.cache.store', 'does-not-exist');

    expect(app(UpstreamStatus::class))->toBe($status)
        ->and(UpstreamStatus::alive('beta'))->toBeTrue()
        ->and(UpstreamStatus::alive('alpha'))->toBeFalse()
        ->and($status->lastBeat('beta'))->not->toBeNull()
        ->and($status->lastBeat('alpha'))->toBeNull();

    $status->set('beta', false)->set('alpha', true);

    expect(UpstreamStatus::alive('beta'))->toBeFalse()
        ->and(UpstreamStatus::alive('alpha'))->toBeTrue();
});

it('only lets a faked heartbeat be set', function (): void {
    expect(fn () => app(UpstreamStatus::class)->set('alpha', true))->toThrow(LogicException::class, 'UpstreamStatus::fake()');
});

it('treats an unreadable heartbeat or a malformed record as not alive', function (): void {
    Cache::put('resonate-upstream:alpha:owner', ['token' => 'x', 'rank' => 'soon', 'connected' => true], 60);

    expect(app(Ownership::class)->current('alpha'))->toBeNull()
        ->and(UpstreamStatus::alive('alpha'))->toBeFalse();

    config()->set('resonate-upstream.cache.store', 'does-not-exist');

    expect(UpstreamStatus::alive('alpha'))->toBeFalse();
});
