<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Closure;
use Fledge\Async\Cancellation;
use Fledge\Async\CancelledException;
use Fledge\Async\DeferredFuture;
use Fledge\Async\WebSocket\Client\WebsocketConnection;
use Fledge\Async\WebSocket\Client\WebsocketConnector;
use Fledge\Async\WebSocket\Client\WebsocketHandshake;
use RuntimeException;

/**
 * Stands in for Fledge's websocket connector. It keeps every cancellation it
 * is handed, as an HTTP client holding on to a request would, and either
 * fails at once or hangs until that cancellation fires.
 */
final class ScriptedWebsocketConnector implements WebsocketConnector
{
    /** @var list<Cancellation|null> */
    public array $retained = [];

    /**
     * @param  (Closure(): never)|null  $fail  Throws the failure of every connect; null hangs instead.
     */
    public function __construct(private readonly ?Closure $fail = null) {}

    public function connect(WebsocketHandshake $handshake, ?Cancellation $cancellation = null): WebsocketConnection
    {
        $this->retained[] = $cancellation;

        if ($this->fail !== null) {
            ($this->fail)();
        }

        if ($cancellation === null) {
            throw new RuntimeException('A hanging connect needs a cancellation.');
        }

        /** @var DeferredFuture<WebsocketConnection> $deferred */
        $deferred = new DeferredFuture;
        $cancellation->subscribe(static function (CancelledException $e) use ($deferred): void {
            if (! $deferred->isComplete()) {
                $deferred->error($e);
            }
        });

        return $deferred->getFuture()->await();
    }
}
