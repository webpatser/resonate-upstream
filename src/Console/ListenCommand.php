<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Console;

use Carbon\CarbonImmutable;
use Closure;
use Fledge\Loop;
use Fledge\Loop\UnsupportedFeatureException;
use Illuminate\Console\Command;
use Illuminate\Contracts\Config\Repository as Config;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Logger\ConsoleLogger;
use Symfony\Component\Console\Output\ConsoleOutputInterface;
use Webpatser\ResonateUpstream\Drivers\DriverFactory;
use Webpatser\ResonateUpstream\Exceptions\InvalidSource;
use Webpatser\ResonateUpstream\Source;

use function Fledge\Async\async;

/**
 * Runs the driver of one source outside Resonate and prints what arrives.
 *
 * For verifying and debugging a source: it writes nothing to the cache or
 * the queue, publishes nothing, ignores the room resolver and stops cleanly
 * on SIGINT or SIGTERM.
 */
#[AsCommand(name: 'resonate-upstream:listen')]
final class ListenCommand extends Command
{
    /**
     * @var string
     */
    protected $signature = 'resonate-upstream:listen
        {source : The source name in config/resonate-upstream.php}
        {--dump : Print every message as one line of JSON}
        {--rooms= : Comma-separated rooms to join on top of the configured ones (Socket.IO only)}
        {--duration= : Stop after this many seconds}';

    /**
     * @var string
     */
    protected $description = 'Connect to an upstream source outside Resonate and print its messages, without writing or publishing anything';

    public function handle(Config $config, DriverFactory $drivers): int
    {
        $name = $this->argument('source');
        $sources = $config->get('resonate-upstream.sources', []);

        if (! is_string($name) || ! is_array($sources) || ! array_key_exists($name, $sources)) {
            $this->components->error(sprintf('No upstream source [%s] in config/resonate-upstream.php.', is_string($name) ? $name : ''));

            return self::FAILURE;
        }

        try {
            $source = Source::fromConfig($name, $sources[$name]);
        } catch (InvalidSource $e) {
            $this->components->error($e->getMessage());

            return self::FAILURE;
        }

        $duration = $this->duration();

        if ($duration === false) {
            $this->components->error('--duration must be a positive number of seconds.');

            return self::FAILURE;
        }

        $driver = $drivers->make($source, new ConsoleLogger($this->output->getOutput()), $this->rooms());
        $dump = (bool) $this->option('dump');

        $driver->onMessage(function (string $event, mixed $payload, array $arguments) use ($source, $dump): void {
            $this->line($this->format($source->name, $event, $payload, $arguments, $dump));
        });

        $driver->onConnected(function () use ($source): void {
            $this->status(sprintf('Connected to [%s].', $source->name));
        });

        $driver->onDisconnected(function (string $reason) use ($source): void {
            $this->status(sprintf('Disconnected from [%s]: %s.', $source->name, $reason));
        });

        $stop = static function () use ($driver): void {
            async($driver->stop(...))->ignore();
        };

        $watchers = $this->signalWatchers($stop);

        if ($duration !== null) {
            $watchers[] = Loop::delay($duration, $stop);
        }

        $this->status(sprintf('Listening to [%s] at %s. Press Ctrl+C to stop.', $source->name, $source->endpoint));

        async(static function () use ($driver, $watchers): void {
            try {
                $driver->run();
            } finally {
                foreach ($watchers as $watcher) {
                    Loop::cancel($watcher);
                }
            }
        })->ignore();

        Loop::run();

        return self::SUCCESS;
    }

    /**
     * @param  array<mixed>  $arguments
     */
    private function format(string $source, string $event, mixed $payload, array $arguments, bool $dump): string
    {
        $time = CarbonImmutable::now()->format(DATE_RFC3339_EXTENDED);
        $flags = JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_INVALID_UTF8_SUBSTITUTE | JSON_PRESERVE_ZERO_FRACTION;

        if ($dump) {
            return (string) json_encode(['time' => $time, 'source' => $source, 'event' => $event, 'payload' => $payload, 'arguments' => $arguments], $flags);
        }

        $json = (string) json_encode($payload, $flags);

        return sprintf('%s  %s  %s', $time, $event, mb_strlen($json) > 200 ? mb_substr($json, 0, 200).'...' : $json);
    }

    /**
     * Status lines go to stderr, so --dump output stays one JSON object per line.
     */
    private function status(string $message): void
    {
        $output = $this->output->getOutput();

        if ($output instanceof ConsoleOutputInterface) {
            $output->getErrorOutput()->writeln('<comment>'.$message.'</comment>');

            return;
        }

        $output->writeln('# '.$message);
    }

    /**
     * @return list<string>
     */
    private function rooms(): array
    {
        $option = $this->option('rooms');

        if (! is_string($option)) {
            return [];
        }

        return array_values(array_unique(array_filter(array_map(trim(...), explode(',', $option)), static fn (string $room): bool => $room !== '')));
    }

    /**
     * @return float|false|null Seconds, false when invalid, null without the option.
     */
    private function duration(): float|false|null
    {
        $option = $this->option('duration');

        if ($option === null) {
            return null;
        }

        if (! is_numeric($option) || (float) $option <= 0) {
            return false;
        }

        return (float) $option;
    }

    /**
     * @param  Closure(): void  $stop
     * @return list<string>
     */
    private function signalWatchers(Closure $stop): array
    {
        $watchers = [];

        foreach (['SIGINT', 'SIGTERM'] as $name) {
            $signal = defined($name) ? constant($name) : null;

            if (! is_int($signal)) {
                continue;
            }

            try {
                $watchers[] = Loop::onSignal($signal, $stop);
            } catch (UnsupportedFeatureException) {
                $this->status('Signal handling is not available; stop with --duration or by killing the process.');

                break;
            }
        }

        return $watchers;
    }
}
