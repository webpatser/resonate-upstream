<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\State;

/**
 * The owner record of a source: which process holds it, how that process
 * ranks, when it last renewed its lease and whether it was connected then.
 *
 * The rank is the boot time of the process in microseconds, so a process
 * started later outranks an older one; the token breaks a tie. Nothing about
 * the order lives in the cache, so losing the cache never makes an older
 * process win.
 *
 * @internal
 */
final readonly class Claim
{
    /**
     * @param  string  $token  Unique per process and source.
     * @param  int  $rank  Boot time of the process in microseconds.
     * @param  float  $renewedAt  Unix time of the last renewal, with microseconds.
     * @param  bool  $connected  Whether the owner's connection was up and its main outlet delivering at that renewal.
     */
    public function __construct(
        public string $source,
        public string $token,
        public int $rank,
        public float $renewedAt,
        public bool $connected = false,
    ) {}

    /**
     * @param  array<mixed>  $record
     */
    public static function fromArray(string $source, array $record): ?self
    {
        $token = $record['token'] ?? null;
        $rank = $record['rank'] ?? null;
        $renewedAt = $record['renewed_at'] ?? null;
        $connected = $record['connected'] ?? false;

        if (! is_string($token) || $token === '' || ! is_int($rank) || (! is_float($renewedAt) && ! is_int($renewedAt)) || ! is_bool($connected)) {
            return null;
        }

        return new self($source, $token, $rank, (float) $renewedAt, $connected);
    }

    /**
     * @return array{token: string, rank: int, renewed_at: float, connected: bool}
     */
    public function toArray(): array
    {
        return [
            'token' => $this->token,
            'rank' => $this->rank,
            'renewed_at' => $this->renewedAt,
            'connected' => $this->connected,
        ];
    }

    /**
     * The same claim, renewed at $now.
     */
    public function renewed(float $now, bool $connected): self
    {
        return new self($this->source, $this->token, $this->rank, $now, $connected);
    }

    public function isFresh(float $now, int $ttl): bool
    {
        return $this->renewedAt + $ttl >= $now;
    }

    public function isSameProcess(self $other): bool
    {
        return $this->token === $other->token;
    }

    /**
     * Whether this claim's process outranks the other one: booted later, or
     * at the same microsecond with the greater token.
     */
    public function outranks(self $other): bool
    {
        if ($this->rank !== $other->rank) {
            return $this->rank > $other->rank;
        }

        return strcmp($this->token, $other->token) > 0;
    }
}
