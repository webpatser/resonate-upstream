<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream;

use Carbon\CarbonImmutable;
use Closure;
use Fledge\Async\CancelledException;
use Fledge\Async\TimeoutCancellation;
use Illuminate\Contracts\Bus\Dispatcher as Bus;
use Illuminate\Contracts\Config\Repository as Config;
use Illuminate\Contracts\Container\Container;
use Psr\Log\LoggerInterface;
use RuntimeException;
use Throwable;
use UnexpectedValueException;
use Webpatser\Resonate\Application;
use Webpatser\Resonate\Plugins\Contracts\ServerPlugin;
use Webpatser\Resonate\Plugins\Contracts\TickScheduler;
use Webpatser\Resonate\Plugins\PluginContext;
use Webpatser\ResonateUpstream\Contracts\RoomResolver;
use Webpatser\ResonateUpstream\Contracts\UpstreamDriver;
use Webpatser\ResonateUpstream\Drivers\DriverFactory;
use Webpatser\ResonateUpstream\Events\UpstreamConnected;
use Webpatser\ResonateUpstream\Events\UpstreamMessageReceived;
use Webpatser\ResonateUpstream\Jobs\DispatchUpstreamMessage;
use Webpatser\ResonateUpstream\Plugin\Jitter;
use Webpatser\ResonateUpstream\Plugin\Outlet;
use Webpatser\ResonateUpstream\Plugin\RunningSource;
use Webpatser\ResonateUpstream\Plugin\SourceLogger;
use Webpatser\ResonateUpstream\Plugin\Throttle;
use Webpatser\ResonateUpstream\State\Claim;
use Webpatser\ResonateUpstream\State\Ownership;

use function Fledge\Async\async;

/**
 * Resonate server plugin that keeps one connection per configured upstream
 * source and passes its messages to a Resonate channel, the queue, or both.
 *
 * boot() runs synchronously before the event loop starts, so it only builds
 * the drivers and starts one fiber per source. That fiber checks ownership
 * about every `ownership.interval` seconds, spread by 10 percent either way
 * (see {@see Ownership}): while this process may hold the source, it runs
 * the driver and renews its lease and heartbeat. Once a newer process holds
 * a fresh lease and reports itself connected, it stops the driver and waits;
 * it takes the source back with a new driver once that lease expires. Every
 * cache call of a check has a time-out of one interval; a call that fails or
 * times out changes nothing. The fiber does not use ticks, because Resonate
 * cancels every tick when a reload starts while the old process keeps
 * running until its drain ends. The only tick refreshes the rooms of sources
 * with a room resolver.
 *
 * The read fiber only hands messages to the outlets ({@see Outlet}); every
 * broadcast and queue push runs in the outlet's own fiber with a time-out,
 * so a hanging queue or cache never keeps the driver from answering pings.
 * The heartbeat counts as connected only while the main outlet (dispatch,
 * else publish) also delivers. Nothing escapes: a broken source is logged
 * and disabled, a failing outlet or ownership check is logged at most once
 * a minute.
 */
final class UpstreamPlugin implements ServerPlugin, TickScheduler
{
    /**
     * Queue drivers that would run listeners inside, or next to, the server.
     *
     * @var list<string>
     */
    public const array UNSAFE_QUEUE_DRIVERS = ['sync', 'deferred', 'background'];

    private ?PluginContext $context = null;

    /** @var array<string, RunningSource> */
    private array $sources = [];

    private float $ownershipInterval = 5.0;

    private float $roomsInterval = 30.0;

    private bool $booted = false;

    private readonly int $rank;

    private readonly Jitter $jitter;

    /**
     * @param  LoggerInterface  $logger  The `log_channel`, else the default channel; see UpstreamServiceProvider.
     * @param  int|null  $rank  Orders this process against others; defaults to its boot time in microseconds.
     * @param  Jitter|null  $jitter  Spreads the check interval; defaults to 10 percent either way.
     */
    public function __construct(
        private readonly Config $config,
        private readonly Container $container,
        private readonly DriverFactory $drivers,
        private readonly Ownership $ownership,
        private readonly Bus $bus,
        private readonly LoggerInterface $logger,
        ?int $rank = null,
        ?Jitter $jitter = null,
    ) {
        $this->rank = $rank ?? Ownership::processRank();
        $this->jitter = $jitter ?? new Jitter;
    }

    /**
     * Build the drivers and start one fiber per source. Awaits nothing.
     */
    #[\Override]
    public function boot(PluginContext $context): void
    {
        if ($this->booted) {
            return;
        }

        $this->booted = true;
        $this->context = $context;
        $this->ownershipInterval = $this->interval('ownership.interval', 5.0);
        $this->roomsInterval = $this->interval('rooms.interval', 30.0);

        $configured = $this->config->get('resonate-upstream.sources', []);

        if (! is_array($configured)) {
            $this->logger->error('resonate-upstream: `sources` must be an array; no source started.');

            return;
        }

        foreach ($configured as $name => $raw) {
            $running = $this->prepare($context, $name, $raw);

            if ($running === null) {
                continue;
            }

            $this->sources[$running->name()] = $running;
            $running->logger->info(sprintf('started with the %s; %s.', $running->source->describe(), $this->describeOutlets($running)));
            $this->start($running);
        }
    }

    /**
     * Only the room refresh is a tick; it may stop during a reload.
     *
     * @return array<int, array{interval: float, callback: callable():void}>
     */
    #[\Override]
    public function ticks(): array
    {
        foreach ($this->sources as $running) {
            if ($running->resolver !== null) {
                return [[
                    'interval' => $this->roomsInterval,
                    'callback' => function (): void {
                        $this->refreshRooms();
                    },
                ]];
            }
        }

        return [];
    }

    /**
     * Ask every room resolver for its rooms and apply them. Never throws.
     *
     * @internal
     */
    public function refreshRooms(): void
    {
        try {
            foreach ($this->sources as $running) {
                if ($running->owning && ! $running->driver->isStopped()) {
                    $this->applyRooms($running);
                }
            }
        } catch (Throwable $e) {
            $this->logger->error('resonate-upstream: room refresh failed: '.$e->getMessage(), ['exception' => $e]);
        }
    }

    /**
     * Stop every source for good. Call from a fiber; closing may suspend.
     *
     * @internal
     */
    public function stop(): void
    {
        foreach ($this->sources as $running) {
            $running->stopping = true;

            try {
                $running->driver->stop();
            } catch (Throwable $e) {
                $running->logger->warning('stopping failed: '.$e->getMessage());
            }

            $running->wake();
        }
    }

    /**
     * The names of the sources that started.
     *
     * @internal
     *
     * @return list<string>
     */
    public function sourceNames(): array
    {
        return array_keys($this->sources);
    }

    /**
     * The current driver of a source.
     *
     * @internal
     */
    public function driver(string $source): ?UpstreamDriver
    {
        return ($this->sources[$source] ?? null)?->driver;
    }

    /**
     * Whether this process holds the source right now.
     *
     * @internal
     */
    public function owns(string $source): bool
    {
        return ($this->sources[$source] ?? null)?->owning === true;
    }

    /**
     * Whether a newer process holds the source and this one waits.
     *
     * @internal
     */
    public function handedOver(string $source): bool
    {
        $running = $this->sources[$source] ?? null;

        return $running !== null && ! $running->owning && $running->handovers > 0;
    }

    /**
     * Whether the source's fiber has ended, which only happens after stop().
     *
     * @internal
     */
    public function finished(string $source): bool
    {
        $running = $this->sources[$source] ?? null;

        return $running === null || $running->finished;
    }

    /**
     * Validate one source and build its driver and outlets; null disables it.
     */
    private function prepare(PluginContext $context, mixed $name, mixed $raw): ?RunningSource
    {
        $label = is_string($name) || is_int($name) ? (string) $name : '?';

        try {
            $source = Source::fromConfig($name, $raw);
            $logger = new SourceLogger($this->logger, $source->name);

            $resolver = null;

            if ($source->roomResolver !== null) {
                $resolver = $this->container->make($source->roomResolver);

                if (! $resolver instanceof RoomResolver) {
                    throw new UnexpectedValueException(sprintf('room_resolver [%s] did not resolve to a %s.', $source->roomResolver, RoomResolver::class));
                }
            }

            $running = new RunningSource(
                source: $source,
                driver: $this->drivers->make($source, $logger),
                resolver: $resolver,
                claim: new Claim($source->name, Ownership::newToken(), $this->rank, 0.0),
                dispatchConnection: $source->dispatch ? $this->dispatchConnection($source, $logger) : null,
                application: $source->publish !== null ? $this->publishApplication($context, $source, $logger) : null,
                logger: $logger,
                throttle: new Throttle,
            );
        } catch (Throwable $e) {
            $this->logger->error(sprintf('resonate-upstream [%s]: source disabled: %s', $label, $e->getMessage()), ['exception' => $e]);

            return null;
        }

        if ($source->publish !== null && $running->application !== null) {
            $running->publish = new Outlet(
                sprintf('publishing to [%s]', $source->publish->channel),
                $source->buffer,
                $source->outletTimeout,
                $logger,
                $running->throttle,
            );
        }

        if ($running->dispatchConnection !== null) {
            $running->dispatch = new Outlet(
                sprintf('queueing on [%s]', $running->dispatchConnection),
                $source->buffer,
                $source->outletTimeout,
                $logger,
                $running->throttle,
                resync: fn (): Closure => $this->recovery($running),
            );
        }

        $this->attach($running, $running->driver);

        return $running;
    }

    /**
     * Wire the callbacks of a driver. They only act while it is the current
     * driver of a source this process holds, and never do I/O themselves.
     */
    private function attach(RunningSource $running, UpstreamDriver $driver): void
    {
        $driver->onMessage(function (string $event, mixed $payload, array $arguments) use ($running, $driver): void {
            if ($running->driver === $driver && $running->owning && ! $running->stopping) {
                $this->deliver($running, $event, $payload, $arguments);
            }
        });

        $driver->onConnected(function () use ($running, $driver): void {
            $running->wake();

            if ($running->driver === $driver && $running->owning && ! $running->stopping) {
                $running->connections++;
                $running->logger->info($running->connections === 1 ? 'connected.' : sprintf('connected again (connection %d).', $running->connections));
                $this->announce($running);
            }
        });

        $driver->onDisconnected(static function (string $reason) use ($running): void {
            $running->wake();
        });
    }

    /**
     * The outlets that are on, for the start line in the log.
     */
    private function describeOutlets(RunningSource $running): string
    {
        $outlets = [];

        if ($running->publish !== null && $running->source->publish !== null) {
            $outlets[] = sprintf('publishing to [%s]', $running->source->publish->channel);
        }

        if ($running->dispatch !== null) {
            $outlets[] = sprintf(
                'queueing on [%s]%s',
                $running->dispatchConnection,
                $running->source->queueName !== null ? sprintf(' queue [%s]', $running->source->queueName) : '',
            );
        }

        return $outlets === [] ? 'no outlet is on' : implode(' and ', $outlets);
    }

    /**
     * The Resonate app of the publish outlet, resolved once; null switches
     * the outlet off.
     */
    private function publishApplication(PluginContext $context, Source $source, LoggerInterface $logger): ?Application
    {
        try {
            return $context->application($source->publish?->app);
        } catch (Throwable $e) {
            $logger->error(sprintf(
                'publish outlet disabled: Resonate app [%s] cannot be resolved (%s). Set publish.app to the app id when the server has several apps. The dispatch outlet is unaffected.',
                $source->publish->app ?? 'the only app',
                $e->getMessage() !== '' ? $e->getMessage() : class_basename($e),
            ));

            return null;
        }
    }

    /**
     * The queue connection of the dispatch outlet, or null when it must stay off.
     */
    private function dispatchConnection(Source $source, LoggerInterface $logger): ?string
    {
        $connection = $source->queueConnection ?? $this->config->get('queue.default');

        if (! is_string($connection) || $connection === '') {
            $logger->error('dispatch outlet disabled: no queue connection is configured. The publish outlet is unaffected.');

            return null;
        }

        $problem = $this->unsafeQueue($connection, []);

        if ($problem !== null) {
            $logger->error(sprintf('dispatch outlet disabled: %s The publish outlet is unaffected.', $problem));

            return null;
        }

        return $connection;
    }

    /**
     * Why a queue connection must not be used from the server, or null when
     * it may. A `failover` connection is only as safe as every connection it
     * falls back on.
     *
     * @param  list<string>  $seen  Failover connections already on the path, against cycles.
     */
    private function unsafeQueue(string $connection, array $seen): ?string
    {
        $driver = $this->config->get('queue.connections.'.$connection.'.driver');

        if (! is_string($driver) || $driver === '') {
            return sprintf('queue connection [%s] is not configured.', $connection);
        }

        $driver = strtolower($driver);

        if (in_array($driver, self::UNSAFE_QUEUE_DRIVERS, true)) {
            return sprintf(
                'queue connection [%s] uses the [%s] driver, which would run listeners in or next to the Resonate server. Use a real queue.',
                $connection,
                $driver,
            );
        }

        if ($driver !== 'failover') {
            return null;
        }

        if (in_array($connection, $seen, true)) {
            return sprintf('failover queue connection [%s] refers to itself.', $connection);
        }

        $fallbacks = $this->config->get('queue.connections.'.$connection.'.connections');

        if (! is_array($fallbacks) || $fallbacks === []) {
            return sprintf('failover queue connection [%s] lists no connections.', $connection);
        }

        foreach ($fallbacks as $fallback) {
            if (! is_string($fallback) || $fallback === '') {
                return sprintf('failover queue connection [%s] lists an invalid connection.', $connection);
            }

            $problem = $this->unsafeQueue($fallback, [...$seen, $connection]);

            if ($problem !== null) {
                return sprintf('failover queue connection [%s] falls back on a refused connection: %s', $connection, $problem);
            }
        }

        return null;
    }

    private function start(RunningSource $running): void
    {
        async(function () use ($running): void {
            try {
                $this->monitor($running);
            } catch (Throwable $e) {
                $this->logger->error(sprintf('resonate-upstream [%s]: source stopped unexpectedly: %s', $running->name(), $e->getMessage()), ['exception' => $e]);
            } finally {
                $running->finished = true;
            }
        })->ignore();
    }

    /**
     * The source fiber: check ownership, sleep, repeat, until stop().
     */
    private function monitor(RunningSource $running): void
    {
        while (! $running->stopping) {
            try {
                $this->check($running);
            } catch (Throwable $e) {
                if ($running->throttle->allows('check')) {
                    $running->logger->warning('ownership check failed; keeping the current state: '.$e->getMessage());
                }
            }

            if ($running->stopping) {
                break;
            }

            $running->sleep($this->jitter->apply($this->ownershipInterval));
        }

        $this->settle($running);
    }

    /**
     * One ownership check. A failed or timed-out read or write throws and
     * changes nothing: an owner keeps its connection, a waiting process
     * keeps waiting.
     */
    private function check(RunningSource $running): void
    {
        $name = $running->name();

        if ($running->owning) {
            $record = $this->cached($running, fn (): ?Claim => $this->ownership->current($name));
            $now = $this->ownership->now();

            if (! $this->ownership->mayHold($running->claim, $record, null, $now)) {
                if ($record?->connected === true) {
                    $this->handOver($running, $record);
                } else {
                    $this->defer($running, $record);
                }

                return;
            }

            $running->deferringTo = null;
            $running->claim = $running->claim->renewed($now, $this->delivering($running));
            $claim = $running->claim;
            $this->cached($running, function () use ($claim): void {
                $this->ownership->write($claim);
            });

            return;
        }

        $first = ! $running->checked;
        $running->checked = true;

        try {
            $record = $this->cached($running, fn (): ?Claim => $this->ownership->current($name));
        } catch (Throwable $e) {
            if (! $first) {
                throw $e;
            }

            $running->logger->warning('could not read ownership, connecting anyway: '.$e->getMessage());
            $this->takeOver($running);

            return;
        }

        $now = $this->ownership->now();
        $this->remember($running, $record, $now);

        if (! $this->ownership->mayHold($running->claim, $record, $running->remembered, $now)) {
            return;
        }

        $taking = $running->claim->renewed($now, false);

        try {
            $this->cached($running, function () use ($taking): void {
                $this->ownership->write($taking);
            });
        } catch (Throwable $e) {
            if (! $first) {
                throw $e;
            }

            $running->logger->warning('could not record ownership, connecting anyway: '.$e->getMessage());
        }

        $running->claim = $taking;
        $this->takeOver($running);
    }

    /**
     * Run one cache call with a time-out of one ownership interval.
     *
     * A call that is still running from an earlier check is not joined by a
     * second one, so a cache that hangs costs one fiber, not one per check.
     *
     * @template T
     *
     * @param  Closure(): T  $call
     * @return T
     *
     * @throws Throwable When the call fails, times out, or an earlier one still runs.
     */
    private function cached(RunningSource $running, Closure $call): mixed
    {
        if ($running->cacheCall !== null && ! $running->cacheCall->isComplete()) {
            throw new RuntimeException('an earlier cache call has not returned yet.');
        }

        $future = async($call);
        $future->ignore();
        $running->cacheCall = $future;

        try {
            return $future->await(new TimeoutCancellation($this->ownershipInterval));
        } catch (CancelledException) {
            throw new RuntimeException(sprintf('the cache did not answer within %.2f s.', $this->ownershipInterval));
        }
    }

    /**
     * Whether the connection is up and the main outlet delivers, which is
     * what the heartbeat reports as connected.
     */
    private function delivering(RunningSource $running): bool
    {
        $connected = $running->driver->isConnected();
        $healthy = $running->mainOutlet()?->healthy() ?? true;

        return $connected && $healthy;
    }

    /**
     * A newer process claimed the source but is not connected yet: keep this
     * connection and leave its record alone until it is, or until its lease
     * expires and this process renews its own again.
     */
    private function defer(RunningSource $running, ?Claim $record): void
    {
        if ($record === null || $running->deferringTo === $record->token) {
            return;
        }

        $running->deferringTo = $record->token;
        $running->logger->info('a newer Resonate process claimed the source; keeping this connection until that one is connected.');
    }

    /**
     * Keep the freshest lease of a process that outranks this one.
     */
    private function remember(RunningSource $running, ?Claim $record, float $now): void
    {
        if ($record === null
            || $record->isSameProcess($running->claim)
            || ! $record->outranks($running->claim)
            || ! $record->isFresh($now, $this->ownership->ttl())) {
            return;
        }

        if ($running->remembered === null || $record->renewedAt >= $running->remembered->renewedAt) {
            $running->remembered = $record;
        }
    }

    /**
     * Start the driver; after a handover, a new one.
     */
    private function takeOver(RunningSource $running): void
    {
        if ($running->driverStarted) {
            $driver = $this->drivers->make($running->source, $running->logger);
            $this->attach($running, $driver);
            $running->driver = $driver;
            $running->driverStarted = false;
            $running->logger->info('the newer Resonate process stopped renewing its lease; this process connects again.');
        } else {
            $running->logger->info('this process holds the source; connecting.');
        }

        $running->remembered = null;
        $running->deferringTo = null;
        $running->owning = true;
        $running->driverStarted = true;

        $this->applyRooms($running);

        $driver = $running->driver;

        $running->driverRun = async(static function () use ($driver, $running): void {
            try {
                $driver->run();
            } catch (Throwable $e) {
                $running->logger->error('driver stopped unexpectedly: '.$e->getMessage(), ['exception' => $e]);
            } finally {
                $running->wake();
            }
        });
    }

    /**
     * A newer process holds a fresh lease and is connected: stop sending,
     * close the connection.
     */
    private function handOver(RunningSource $running, Claim $record): void
    {
        $running->owning = false;
        $running->remembered = $record;
        $running->deferringTo = null;
        $running->handovers++;
        $running->logger->info('a newer Resonate process holds the source and is connected; closing this connection. This process connects again if that one stops renewing its lease.');

        $running->driver->stop();
    }

    /**
     * After stop(): close the connection and the outlets, release the source.
     */
    private function settle(RunningSource $running): void
    {
        try {
            $running->driver->stop();
            $running->driverRun?->await();

            if ($running->owning) {
                $running->owning = false;
                $claim = $running->claim;
                $this->cached($running, function () use ($claim): void {
                    $this->ownership->release($claim);
                });
            }
        } catch (Throwable $e) {
            $running->logger->warning('cleaning up failed: '.$e->getMessage());
        } finally {
            $running->publish?->close();
            $running->dispatch?->close();
            $running->logger->info('stopped.');
        }
    }

    private function applyRooms(RunningSource $running): void
    {
        if ($running->resolver === null) {
            return;
        }

        try {
            $rooms = $running->source->rooms;

            foreach (self::roomNames($running->resolver->rooms($running->name())) as $room) {
                if (! in_array($room, $rooms, true)) {
                    $rooms[] = $room;
                }
            }

            $running->driver->setRooms($rooms);
        } catch (Throwable $e) {
            $running->logger->warning('room resolver failed, keeping the current rooms: '.$e->getMessage());
        }
    }

    /**
     * Runs in the read fiber: hands the message to the outlets, no I/O.
     *
     * @param  list<mixed>  $arguments
     */
    private function deliver(RunningSource $running, string $event, mixed $payload, array $arguments): void
    {
        $source = $running->source;
        $receivedAt = CarbonImmutable::now();
        $context = $this->context;
        $target = $source->publish;
        $application = $running->application;

        if ($running->publish !== null && $context !== null && $target !== null && $application !== null) {
            $data = [
                'source' => $source->name,
                'event' => $event,
                'payload' => $payload,
                'arguments' => $arguments,
                'received_at' => $receivedAt->format(DATE_RFC3339_EXTENDED),
            ];

            $running->publish->push(static function () use ($context, $application, $target, $data): void {
                $context->broadcast($application, $target->channel, $target->event, $data);
            });
        }

        if ($running->dispatch !== null) {
            $message = new UpstreamMessageReceived($source->name, $event, $payload, $arguments, $receivedAt);

            $running->dispatch->push(function () use ($running, $message): void {
                $this->queue($running, $message);
            });
        }
    }

    /**
     * Runs in the read fiber after every successful (re)connect. The
     * announcement is never dropped from the outlet's buffer.
     */
    private function announce(RunningSource $running): void
    {
        $connected = new UpstreamConnected($running->name(), CarbonImmutable::now(), UpstreamConnected::CONNECTED);

        $running->dispatch?->announce(function () use ($running, $connected): void {
            $this->queue($running, $connected);
        });
    }

    /**
     * The announcement the dispatch outlet queues after it lost messages.
     * Runs in the outlet's fiber; skipped once this process no longer holds
     * the source.
     *
     * @return Closure(): void
     */
    private function recovery(RunningSource $running): Closure
    {
        $recovered = new UpstreamConnected($running->name(), CarbonImmutable::now(), UpstreamConnected::RECOVERED);

        return function () use ($running, $recovered): void {
            if ($running->owning && ! $running->stopping) {
                $this->queue($running, $recovered);
            }
        };
    }

    /**
     * Runs in the dispatch outlet's fiber.
     */
    private function queue(RunningSource $running, UpstreamMessageReceived|UpstreamConnected $event): void
    {
        $this->bus->dispatch(
            new DispatchUpstreamMessage($event)
                ->onConnection($running->dispatchConnection)
                ->onQueue($running->source->queueName),
        );
    }

    private function interval(string $key, float $default): float
    {
        $value = $this->config->get('resonate-upstream.'.$key, $default);

        if ((! is_int($value) && ! is_float($value)) || $value <= 0) {
            $this->logger->warning(sprintf('resonate-upstream: `%s` must be a positive number of seconds; using %s.', $key, $default));

            return $default;
        }

        return (float) $value;
    }

    /**
     * @return list<string>
     */
    private static function roomNames(mixed $rooms): array
    {
        if (! is_array($rooms)) {
            return [];
        }

        $names = [];

        foreach ($rooms as $room) {
            if (is_string($room) && $room !== '') {
                $names[] = $room;
            }
        }

        return $names;
    }
}
