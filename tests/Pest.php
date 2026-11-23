<?php

declare(strict_types=1);

use Fledge\Loop;
use Illuminate\Contracts\Bus\Dispatcher as BusDispatcher;
use Webpatser\ResonateUpstream\Contracts\ConnectorFactory;
use Webpatser\ResonateUpstream\Contracts\TransportConnector;
use Webpatser\ResonateUpstream\Testing\FakeConnectorFactory;
use Webpatser\ResonateUpstream\Tests\Support\RecordingLogger;
use Webpatser\ResonateUpstream\Tests\TestCase;
use Webpatser\ResonateUpstream\UpstreamPlugin;

use function Fledge\Async\async;
use function Fledge\Async\delay;

uses(TestCase::class)->in(__DIR__.'/Feature');

/**
 * Run a test body in a fiber on the event loop, failing after $timeout seconds.
 */
function runLoop(Closure $body, float $timeout = 5.0): void
{
    $error = null;

    $watchdog = Loop::delay($timeout, function () use (&$error): void {
        $error = 'event loop timed out';
        Loop::getDriver()->stop();
    });

    async(function () use ($body, &$error, $watchdog): void {
        try {
            $body();
        } catch (Throwable $e) {
            $error = $e;
        } finally {
            Loop::cancel($watchdog);
            Loop::getDriver()->stop();
        }
    })->ignore();

    Loop::run();

    if ($error instanceof Throwable) {
        throw $error;
    }

    if (is_string($error)) {
        throw new RuntimeException($error);
    }
}

/**
 * Yield to the loop so other fibers can work through what is queued.
 */
function settle(float $seconds = 0.01): void
{
    delay($seconds);
}

/**
 * A valid Socket.IO source config with fast reconnects, overridable per key.
 *
 * @param  array<string, mixed>  $overrides
 * @return array<string, mixed>
 */
function sourceConfig(array $overrides = []): array
{
    return array_replace([
        'driver' => 'socketio',
        'url' => 'https://upstream.test',
        'headers' => ['User-Agent' => 'resonate-upstream tests'],
        'rooms' => ['lobby'],
        'events' => ['update'],
        'publish' => ['channel' => 'private-upstream.alpha', 'event' => 'upstream.message'],
        'dispatch' => true,
        'queue' => ['connection' => 'redis', 'name' => 'upstream'],
        'reconnect' => ['min' => 0.01, 'max' => 0.02],
    ], $overrides);
}

/**
 * Configure the sources and hand them scripted connectors.
 *
 * @param  array<string, array<string, mixed>|mixed>  $sources
 * @param  array<string, TransportConnector|Throwable>  $connectors
 */
function upstream(array $sources, array $connectors = []): FakeConnectorFactory
{
    config()->set('resonate-upstream.sources', $sources);

    $factory = new FakeConnectorFactory($connectors);
    app()->instance(ConnectorFactory::class, $factory);

    return $factory;
}

/**
 * A plugin built by the container, logging into $logger. Each call stands
 * for a process booted later than the one before, unless $rank says otherwise.
 */
function upstreamPlugin(?RecordingLogger $logger = null, ?int $rank = null, ?BusDispatcher $bus = null): UpstreamPlugin
{
    static $next = 1_000_000;

    $parameters = ['logger' => $logger ?? new RecordingLogger, 'rank' => $rank ?? ++$next];

    if ($bus !== null) {
        $parameters['bus'] = $bus;
    }

    return app()->make(UpstreamPlugin::class, $parameters);
}

/**
 * Stop the plugin and let its fibers wind down.
 */
function stopPlugin(UpstreamPlugin $plugin): void
{
    $plugin->stop();
    settle(0.05);
}

/**
 * Every class, interface or function name a PHP source refers to, without
 * a leading backslash: imports as well as fully qualified names in code.
 *
 * @return list<string>
 */
function referencedNames(string $source): array
{
    $names = [];

    foreach (PhpToken::tokenize($source) as $token) {
        if ($token->is([T_NAME_QUALIFIED, T_NAME_FULLY_QUALIFIED])) {
            $names[] = ltrim($token->text, '\\');
        }
    }

    return $names;
}

/**
 * Names in $source that fall under one of the forbidden namespace prefixes.
 *
 * @param  list<string>  $prefixes  Namespace prefixes ending in a backslash.
 * @return list<string>
 */
function forbiddenReferences(string $source, array $prefixes): array
{
    return array_values(array_filter(
        referencedNames($source),
        static function (string $name) use ($prefixes): bool {
            foreach ($prefixes as $prefix) {
                if (str_starts_with($name.'\\', $prefix)) {
                    return true;
                }
            }

            return false;
        },
    ));
}
