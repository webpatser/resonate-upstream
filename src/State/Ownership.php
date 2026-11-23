<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\State;

use Carbon\CarbonImmutable;

/**
 * Decides which Resonate process holds the connection of a source.
 *
 * Resonate has no shutdown hook for plugins, and during `resonate:reload`
 * the old process keeps running until its drain ends. Each source has one
 * owner record in the cache, holding a lease that its owner renews at every
 * check. A process may hold the source unless a process that outranks it
 * (see {@see Claim::outranks()}) holds a fresh lease. So a newly started
 * process claims at once, and any live process, also one that handed the
 * source over before, takes it back once the lease of the newer one expired
 * or vanished. The plugin lets an owner close its connection only once the
 * newer record also says connected; until then the owner keeps it and
 * leaves that record alone.
 *
 * The record is written without compare-and-set. When the read and write of
 * one process fall between the read and write of another, each reads its
 * own record back and both go on. That cannot last: the plugin spreads its
 * check interval by 10 percent either way, so the two drift out of phase
 * within a few checks, and at the first check where they do not interleave
 * the lower-ranked one sees the higher-ranked record. Every method that
 * reads or writes talks to the cache and may throw: call them from a fiber,
 * never from a plugin's boot().
 *
 * @internal
 */
final class Ownership
{
    public function __construct(private readonly StateStore $state) {}

    /**
     * A unique token for one process's claim.
     */
    public static function newToken(): string
    {
        return bin2hex(random_bytes(16));
    }

    /**
     * The boot time of this PHP process in microseconds.
     */
    public static function processRank(): int
    {
        $started = $_SERVER['REQUEST_TIME_FLOAT'] ?? null;
        $seconds = is_float($started) || is_int($started) ? (float) $started : microtime(true);

        return (int) round($seconds * 1_000_000);
    }

    /**
     * Unix time with microseconds; follows Carbon's test clock.
     */
    public function now(): float
    {
        return CarbonImmutable::now()->getPreciseTimestamp() / 1_000_000;
    }

    /**
     * Seconds a lease stays valid without renewal.
     */
    public function ttl(): int
    {
        return $this->state->heartbeatTtl();
    }

    /**
     * The owner record of the source; null when there is none or it is unreadable.
     */
    public function current(string $source): ?Claim
    {
        $value = $this->state->store()->get($this->key($source));

        return is_array($value) ? Claim::fromArray($source, $value) : null;
    }

    /**
     * Record the claim as owner, with a fresh lease.
     */
    public function write(Claim $claim): void
    {
        $this->state->store()->put($this->key($claim->source), $claim->toArray(), $this->ttl());
    }

    /**
     * Give up the source, if the claim still owns it.
     */
    public function release(Claim $claim): void
    {
        $current = $this->current($claim->source);

        if ($current !== null && $current->isSameProcess($claim)) {
            $this->state->store()->forget($this->key($claim->source));
        }
    }

    /**
     * Whether $mine may hold the source: no other process that outranks it
     * holds a fresh lease, neither in the record read now nor in the lease
     * this process remembers from an earlier read.
     */
    public function mayHold(Claim $mine, ?Claim $record, ?Claim $remembered, float $now): bool
    {
        $ttl = $this->ttl();

        foreach ([$record, $remembered] as $other) {
            if ($other === null || $other->isSameProcess($mine) || ! $other->isFresh($now, $ttl)) {
                continue;
            }

            if ($other->outranks($mine)) {
                return false;
            }
        }

        return true;
    }

    private function key(string $source): string
    {
        return $this->state->key($source, 'owner');
    }
}
