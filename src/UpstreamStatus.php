<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream;

use Carbon\CarbonImmutable;
use Illuminate\Container\Container;
use LogicException;
use Throwable;
use Webpatser\ResonateUpstream\State\Ownership;

/**
 * The heartbeat of every source, read from the owner record.
 *
 * The owning Resonate process renews its record about every
 * `ownership.interval` seconds and marks it connected only while its
 * connection is up and its main outlet delivers (dispatch, else publish).
 * A source is alive while the record says connected and was renewed within
 * `heartbeat.ttl` seconds. A process that dies leaves a record that expires
 * after `heartbeat.ttl` seconds. Applications read it with alive() to decide
 * whether to fall back on polling.
 *
 * In tests, fake() replaces the heartbeat with fixed answers.
 */
final class UpstreamStatus
{
    /**
     * Fixed answers per source while faked; null reads the cache.
     *
     * @var array<string, bool>|null
     */
    private ?array $faked = null;

    public function __construct(private readonly Ownership $ownership) {}

    /**
     * Whether the source is connected and delivering right now, as far as
     * the heartbeat tells. False when the heartbeat cannot be read.
     *
     * The record carries the Resonate server's clock and is compared with
     * the caller's clock, so both hosts must keep time with NTP: a caller
     * whose clock runs more than `heartbeat.ttl` seconds ahead always gets
     * false.
     */
    public static function alive(string $source): bool
    {
        return Container::getInstance()->make(self::class)->isAlive($source);
    }

    /**
     * Replace the heartbeat in the container with fixed answers, for tests.
     * A source not listed is not alive; change answers with set().
     *
     * @param  array<string, bool>  $sources  Whether each source is alive, keyed by source name.
     */
    public static function fake(array $sources = []): self
    {
        $container = Container::getInstance();
        $status = new self($container->make(Ownership::class));
        $status->faked = [];

        foreach ($sources as $source => $alive) {
            $status->set($source, $alive);
        }

        $container->instance(self::class, $status);

        return $status;
    }

    /**
     * Set the answer for one source of a faked heartbeat.
     *
     * @throws LogicException When the heartbeat is not faked.
     */
    public function set(string $source, bool $alive): self
    {
        if ($this->faked === null) {
            throw new LogicException('Only a heartbeat from UpstreamStatus::fake() can be set.');
        }

        $this->faked[$source] = $alive;

        return $this;
    }

    public function isAlive(string $source): bool
    {
        return $this->lastBeat($source) !== null;
    }

    /**
     * When the owner last renewed the heartbeat while connected and
     * delivering; null without a valid heartbeat, also when the cache
     * cannot be read. A faked heartbeat answers now() for a live source.
     */
    public function lastBeat(string $source): ?CarbonImmutable
    {
        if ($this->faked !== null) {
            return ($this->faked[$source] ?? false) ? CarbonImmutable::now() : null;
        }

        try {
            $claim = $this->ownership->current($source);
        } catch (Throwable) {
            return null;
        }

        if ($claim === null || ! $claim->connected || ! $claim->isFresh($this->ownership->now(), $this->ownership->ttl())) {
            return null;
        }

        return CarbonImmutable::createFromTimestamp($claim->renewedAt);
    }
}
