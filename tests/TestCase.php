<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Tests;

use Illuminate\Support\ServiceProvider;
use Orchestra\Testbench\TestCase as Testbench;
use Webpatser\ResonateUpstream\Tests\Support\FlakyStore;
use Webpatser\ResonateUpstream\Tests\Support\HangingStore;
use Webpatser\ResonateUpstream\Tests\Support\MutableRooms;
use Webpatser\ResonateUpstream\UpstreamServiceProvider;

class TestCase extends Testbench
{
    protected function setUp(): void
    {
        parent::setUp();

        MutableRooms::reset();
        FlakyStore::reset();
        HangingStore::reset();
    }

    /**
     * Get the package providers.
     *
     * @return array<int, class-string<ServiceProvider>>
     */
    protected function getPackageProviders($app): array
    {
        return [
            UpstreamServiceProvider::class,
        ];
    }

    /**
     * Short intervals, so no test waits for real; an array cache and a queue
     * connection that is allowed for the dispatch outlet.
     */
    protected function defineEnvironment($app): void
    {
        $app['config']->set('cache.default', 'array');
        $app['config']->set('queue.default', 'redis');
        $app['config']->set('resonate-upstream.ownership.interval', 0.01);
        $app['config']->set('resonate-upstream.rooms.interval', 0.05);
    }
}
