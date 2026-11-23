<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Contracts;

use Closure;

/**
 * A long-running connection to one upstream source.
 *
 * run() keeps the connection up, reconnecting with backoff, until stop().
 * A driver cannot be started again after stop(). Callbacks run in the fiber
 * that called run(); while one runs, nothing is read, so they must not wait
 * for I/O.
 *
 * @internal
 */
interface UpstreamDriver
{
    /**
     * Called for every message passed on with the event name, the payload and
     * the raw argument list (a plain websocket passes `[$payload]`).
     *
     * @param  Closure(string, mixed, list<mixed>): void  $callback
     */
    public function onMessage(Closure $callback): void;

    /**
     * Called after every successful (re)connect.
     *
     * @param  Closure(): void  $callback
     */
    public function onConnected(Closure $callback): void;

    /**
     * Called with a reason when an established connection ends.
     *
     * @param  Closure(string): void  $callback
     */
    public function onDisconnected(Closure $callback): void;

    /**
     * Replace the rooms to be in. Safe to call from another fiber; drivers
     * without rooms ignore it.
     *
     * @param  list<string>  $rooms
     */
    public function setRooms(array $rooms): void;

    /**
     * Connect and keep reconnecting until stop(). Never throws.
     */
    public function run(): void;

    /**
     * Stop for good. Safe to call from any fiber and more than once; may
     * suspend the caller while the connection closes.
     */
    public function stop(): void;

    public function isConnected(): bool;

    public function isStopped(): bool;
}
