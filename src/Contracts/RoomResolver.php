<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Contracts;

/**
 * Supplies the dynamic rooms of a Socket.IO source.
 *
 * Asked once when the source connects and then on every room tick, with the
 * name of the source, so one class can serve several sources. The result is
 * added to the source's fixed `rooms`; rooms that disappear are left.
 *
 * Runs inside the Resonate server process: it must be fiber-safe and quick.
 * Read from a fiber-safe cache store that another process keeps up to date;
 * never query a database or call a slow HTTP API from here.
 */
interface RoomResolver
{
    /**
     * @param  string  $source  The source name from `resonate-upstream.sources`.
     * @return list<string>
     */
    public function rooms(string $source): array;
}
