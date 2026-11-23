<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Artisan;
use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;
use Webpatser\ResonateUpstream\Drivers\FledgeConnectorFactory;
use Webpatser\ResonateUpstream\UpstreamPlugin;

it('merges the default config', function (): void {
    expect(config('resonate-upstream.sources'))->toBe([])
        ->and(config('resonate-upstream.cache.prefix'))->toBe('resonate-upstream')
        ->and(config('resonate-upstream.heartbeat.ttl'))->toBe(40);
});

it('binds the Fledge connector factory and resolves the plugin', function (): void {
    expect(app(ConnectorFactory::class))->toBeInstanceOf(FledgeConnectorFactory::class)
        ->and(app(UpstreamPlugin::class))->toBeInstanceOf(UpstreamPlugin::class);
});

it('registers the listen command', function (): void {
    expect(Artisan::all())->toHaveKey('resonate-upstream:listen');
});
