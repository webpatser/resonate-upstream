<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\State;

use Illuminate\Contracts\Cache\Factory as CacheFactory;
use Illuminate\Contracts\Cache\Repository;
use Illuminate\Contracts\Config\Repository as Config;

/**
 * The cache store that holds the owner record of every source.
 *
 * `resonate-upstream.cache.store` selects the store (null for the default),
 * `resonate-upstream.cache.prefix` namespaces the keys. Inside the Resonate
 * process the store must be fiber-safe, for example Redis with the Fledge
 * client.
 *
 * @internal
 */
final class StateStore
{
    public function __construct(
        private readonly CacheFactory $cache,
        private readonly Config $config,
    ) {}

    public function store(): Repository
    {
        $name = $this->config->get('resonate-upstream.cache.store');

        return $this->cache->store(is_string($name) && $name !== '' ? $name : null);
    }

    /**
     * The key of one piece of state of a source: `{prefix}:{source}:{part}`.
     */
    public function key(string $source, string $part): string
    {
        $prefix = $this->config->get('resonate-upstream.cache.prefix');

        return (is_string($prefix) && $prefix !== '' ? $prefix : 'resonate-upstream').':'.$source.':'.$part;
    }

    /**
     * Seconds between ownership checks; every check renews the lease.
     */
    public function ownershipInterval(): float
    {
        $interval = $this->config->get('resonate-upstream.ownership.interval', 5.0);

        return (is_int($interval) || is_float($interval)) && $interval > 0 ? (float) $interval : 5.0;
    }

    /**
     * Seconds a lease, and so the heartbeat, stays valid without renewal.
     *
     * Raised to at least two ownership intervals plus one second, so one
     * slow check never lets a live owner's lease expire.
     */
    public function heartbeatTtl(): int
    {
        $ttl = $this->config->get('resonate-upstream.heartbeat.ttl', 40);
        $ttl = is_int($ttl) || is_float($ttl) ? (int) ceil($ttl) : 40;

        return max($ttl, (int) ceil(2 * $this->ownershipInterval()) + 1, 1);
    }
}
