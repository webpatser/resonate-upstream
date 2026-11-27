<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream;

use Illuminate\Contracts\Config\Repository as Config;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Log\LogManager;
use Illuminate\Support\ServiceProvider;
use Psr\Log\LoggerInterface;
use Webpatser\ResonateUpstream\Console\ListenCommand;
use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;
use Webpatser\ResonateUpstream\Drivers\FledgeConnectorFactory;
use Webpatser\ResonateUpstream\State\Ownership;
use Webpatser\ResonateUpstream\State\StateStore;

/**
 * Wires resonate-upstream into a host Laravel application.
 *
 * Merges and publishes the config, binds the support services and registers
 * the listen command. The server plugin is registered by the host in
 * `config/reverb.php` under `servers.reverb.plugins`; it logs to the channel
 * in `resonate-upstream.log_channel`, or to the default channel when that
 * is null.
 */
class UpstreamServiceProvider extends ServiceProvider
{
    /**
     * Register the package services.
     */
    #[\Override]
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/resonate-upstream.php', 'resonate-upstream');

        $this->app->bindIf(ConnectorFactory::class, FledgeConnectorFactory::class);
        $this->app->singletonIf(StateStore::class);
        $this->app->singletonIf(Ownership::class);
        $this->app->singletonIf(UpstreamStatus::class);

        $this->app->when(UpstreamPlugin::class)
            ->needs(LoggerInterface::class)
            ->give(static fn (Application $app): LoggerInterface => self::logger($app));
    }

    /**
     * Bootstrap the package services.
     */
    public function boot(): void
    {
        if ($this->app->runningInConsole()) {
            $this->publishes([
                __DIR__.'/../config/resonate-upstream.php' => $this->app->configPath('resonate-upstream.php'),
            ], 'resonate-upstream-config');

            $this->commands([ListenCommand::class]);
        }
    }

    /**
     * The logger of the server plugin: `log_channel`, else the default one.
     */
    private static function logger(Application $app): LoggerInterface
    {
        $channel = $app->make(Config::class)->get('resonate-upstream.log_channel');
        if (is_string($channel) && $channel !== '') {
            return $app->make(LogManager::class)->channel($channel);
        }

        return $app->make(LoggerInterface::class);
    }
}
