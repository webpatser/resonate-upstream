<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Plugin;

use Fledge\Async\CancelledException;
use Fledge\Async\DeferredCancellation;
use Fledge\Async\Future;
use Webpatser\Resonate\Application;
use Webpatser\ResonateUpstream\Contracts\RoomResolver;
use Webpatser\ResonateUpstream\Contracts\UpstreamDriver;
use Webpatser\ResonateUpstream\Source;
use Webpatser\ResonateUpstream\State\Claim;

use function Fledge\Async\delay;

/**
 * The state of one source inside the plugin.
 *
 * @internal
 */
final class RunningSource
{
    /**
     * The current driver. A stopped driver cannot run again, so taking the
     * source back after a handover replaces it.
     */
    public UpstreamDriver $driver;

    /**
     * Whether the current driver has been started.
     */
    public bool $driverStarted = false;

    /**
     * The fiber running the current driver.
     *
     * @var Future<void>|null
     */
    public ?Future $driverRun = null;

    /**
     * This process holds the source and its driver runs.
     */
    public bool $owning = false;

    /**
     * Whether the first ownership check ran.
     */
    public bool $checked = false;

    /**
     * How often a newer process took the source over from this one.
     */
    public int $handovers = 0;

    /**
     * The freshest lease seen of a process that outranks this one; it keeps
     * this process from claiming while that lease is fresh, even when the
     * record itself vanished from the cache.
     */
    public ?Claim $remembered = null;

    /**
     * The plugin was stopped.
     */
    public bool $stopping = false;

    /**
     * The source fiber has ended.
     */
    public bool $finished = false;

    /**
     * The token of a newer process whose claim this owner defers to while
     * that process is not connected yet; null when there is none.
     */
    public ?string $deferringTo = null;

    /**
     * Connections that completed since the source started.
     */
    public int $connections = 0;

    /**
     * The cache call of the latest ownership check, which may still be
     * running after its time-out.
     *
     * @var Future<mixed>|null
     */
    public ?Future $cacheCall = null;

    public ?Outlet $publish = null;

    public ?Outlet $dispatch = null;

    private DeferredCancellation $wake;

    /**
     * @param  Claim  $claim  This process's claim; renewed at every check while owning.
     * @param  string|null  $dispatchConnection  Queue connection of the dispatch outlet; null when it is off.
     * @param  Application|null  $application  Resonate app of the publish outlet; null when it is off.
     */
    public function __construct(
        public readonly Source $source,
        UpstreamDriver $driver,
        public readonly ?RoomResolver $resolver,
        public Claim $claim,
        public readonly ?string $dispatchConnection,
        public readonly ?Application $application,
        public readonly SourceLogger $logger,
        public readonly Throttle $throttle,
    ) {
        $this->driver = $driver;
        $this->wake = new DeferredCancellation;
    }

    public function name(): string
    {
        return $this->source->name;
    }

    /**
     * The outlet the heartbeat follows: dispatch when it is on, else publish.
     */
    public function mainOutlet(): ?Outlet
    {
        return $this->dispatch ?? $this->publish;
    }

    /**
     * Sleep in the monitor loop until the interval ends or wake() is called.
     */
    public function sleep(float $seconds): void
    {
        try {
            delay($seconds, true, $this->wake->getCancellation());
        } catch (CancelledException) {
            $this->wake = new DeferredCancellation;
        }
    }

    /**
     * Cut the monitor's sleep short. No I/O, safe from any callback.
     */
    public function wake(): void
    {
        $this->wake->cancel();
    }
}
