<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests\Support;

use Throwable;
use Webpatser\Resonate\Application;
use Webpatser\Resonate\Contracts\Connection;
use Webpatser\Resonate\Exceptions\InvalidApplication;
use Webpatser\Resonate\Plugins\PluginContext;
use Webpatser\Resonate\Protocols\Pusher\Managers\ArrayChannelManager;

/**
 * A plugin context that records broadcasts instead of sending them, and
 * can be told to fail. It serves one app, `test-app`, unless told it has
 * several.
 */
final class RecordingPluginContext extends PluginContext
{
    /** @var list<array{app: Application|string|null, channel: string, event: string, data: array<string, mixed>}> */
    public array $broadcasts = [];

    public ?Throwable $failWith = null;

    public bool $severalApps = false;

    public int $applicationLookups = 0;

    public function __construct()
    {
        parent::__construct(new ArrayChannelManager);
    }

    public function application(?string $id = null): Application
    {
        $this->applicationLookups++;

        if ($id === null && $this->severalApps) {
            throw new InvalidApplication;
        }

        return new Application($id ?? 'test-app', 'key', 'secret', 60, 30, ['*'], 10_000);
    }

    /**
     * @param  array<string, mixed>  $data
     */
    public function broadcast(Application|string|null $app, string $channel, string $event, array $data = [], ?Connection $except = null): void
    {
        if ($this->failWith !== null) {
            throw $this->failWith;
        }

        $this->broadcasts[] = ['app' => $app, 'channel' => $channel, 'event' => $event, 'data' => $data];
    }
}
