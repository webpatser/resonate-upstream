<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream;

use InvalidArgumentException;
use Webpatser\ResonateUpstream\Contracts\RoomResolver;
use Webpatser\ResonateUpstream\Drivers\DriverType;
use Webpatser\ResonateUpstream\Exceptions\InvalidSource;
use Webpatser\ResonateUpstream\SocketIo\Endpoint;
use Webpatser\ResonateUpstream\Transport\ConnectionSpec;

/**
 * One validated entry of `resonate-upstream.sources`.
 *
 * @internal
 */
final readonly class Source
{
    public const int DEFAULT_PING_INTERVAL = 10;

    public const int DEFAULT_BUFFER = 1000;

    /**
     * @param  string  $name  The key of the source in the config.
     * @param  string  $url  The url as configured.
     * @param  string  $endpoint  The websocket url the driver connects to.
     * @param  array<string, string|list<string>>  $headers  Request headers sent on every connect.
     * @param  list<string>  $rooms  Rooms joined on every connect (Socket.IO only).
     * @param  class-string<RoomResolver>|null  $roomResolver  Supplies additional rooms (Socket.IO only).
     * @param  list<string>  $events  Socket.IO event names passed on; empty passes every event.
     * @param  PublishTarget|null  $publish  Channel and event of the publish outlet; null switches it off.
     * @param  bool  $dispatch  Whether the dispatch outlet queues Laravel events.
     * @param  string|null  $queueConnection  Queue connection for the dispatch outlet; null for the default.
     * @param  string|null  $queueName  Queue for the dispatch outlet; null for the connection's default.
     * @param  float|null  $idleTimeout  Plain websocket only: reconnect after this many silent seconds; null never.
     * @param  float  $resetAfter  Seconds a connection must stay up before the backoff starts over.
     * @param  float  $refusedDelay  Seconds to wait after the upstream refused the websocket upgrade (4xx).
     * @param  int|null  $pingInterval  Plain websocket only: seconds of silence before a websocket ping; null sends none.
     * @param  int  $buffer  Messages each outlet holds while it is busy; the oldest is dropped beyond that.
     * @param  float  $outletTimeout  Seconds one broadcast or queue push may take before the outlet moves on.
     */
    public function __construct(
        public string $name,
        public DriverType $driver,
        public string $url,
        public string $endpoint,
        public array $headers = [],
        public array $rooms = [],
        public ?string $roomResolver = null,
        public array $events = [],
        public ?PublishTarget $publish = null,
        public bool $dispatch = true,
        public ?string $queueConnection = null,
        public ?string $queueName = null,
        public float $reconnectMin = 5.0,
        public float $reconnectMax = 20.0,
        public float $connectTimeout = 15.0,
        public ?float $idleTimeout = null,
        public float $resetAfter = 30.0,
        public float $refusedDelay = 600.0,
        public ?int $pingInterval = self::DEFAULT_PING_INTERVAL,
        public int $buffer = self::DEFAULT_BUFFER,
        public float $outletTimeout = 5.0,
    ) {}

    /**
     * Validate one raw config entry.
     *
     * @throws InvalidSource When the entry cannot be used.
     */
    public static function fromConfig(mixed $name, mixed $config): self
    {
        if (! is_string($name) || $name === '') {
            throw InvalidSource::because(is_scalar($name) ? (string) $name : '?', 'the source name must be a non-empty string.');
        }

        if (! is_array($config)) {
            throw InvalidSource::because($name, 'the source must be an array.');
        }

        $driverName = $config['driver'] ?? DriverType::SocketIo->value;
        $driver = is_string($driverName) ? DriverType::tryFrom(strtolower($driverName)) : null;

        if ($driver === null) {
            throw InvalidSource::because($name, sprintf(
                'unknown driver [%s]; use socketio or websocket.',
                is_scalar($driverName) ? (string) $driverName : get_debug_type($driverName),
            ));
        }

        $url = $config['url'] ?? null;

        if (! is_string($url) || trim($url) === '') {
            throw InvalidSource::because($name, 'the url is empty.');
        }

        $url = trim($url);

        try {
            $endpoint = $driver === DriverType::SocketIo ? Endpoint::url($url) : self::websocketUrl($url);
        } catch (InvalidArgumentException $e) {
            throw InvalidSource::because($name, $e->getMessage());
        }

        $roomResolver = $config['room_resolver'] ?? null;

        if ($roomResolver !== null) {
            if (! is_string($roomResolver) || ! class_exists($roomResolver)) {
                throw InvalidSource::because($name, sprintf(
                    'room_resolver [%s] is not an existing class.',
                    is_scalar($roomResolver) ? (string) $roomResolver : get_debug_type($roomResolver),
                ));
            }

            if (! is_subclass_of($roomResolver, RoomResolver::class)) {
                throw InvalidSource::because($name, sprintf('room_resolver [%s] does not implement %s.', $roomResolver, RoomResolver::class));
            }
        }

        $queue = $config['queue'] ?? [];

        if (! is_array($queue)) {
            throw InvalidSource::because($name, 'queue must be an array with connection and name.');
        }

        $reconnect = $config['reconnect'] ?? [];

        if (! is_array($reconnect)) {
            throw InvalidSource::because($name, 'reconnect must be an array with min and max.');
        }

        $reconnectMin = self::seconds($name, 'reconnect.min', $reconnect['min'] ?? 5.0);
        $reconnectMax = self::seconds($name, 'reconnect.max', $reconnect['max'] ?? max(20.0, $reconnectMin));

        if ($reconnectMax < $reconnectMin) {
            throw InvalidSource::because($name, 'reconnect.max must not be below reconnect.min.');
        }

        $idleTimeout = $config['idle_timeout'] ?? null;
        $resetAfter = $reconnect['reset_after'] ?? 30.0;

        if ((! is_int($resetAfter) && ! is_float($resetAfter)) || $resetAfter < 0) {
            throw InvalidSource::because($name, 'reconnect.reset_after must be zero or a positive number of seconds.');
        }

        $pingInterval = self::pingInterval($name, $config);

        if ($driver === DriverType::Websocket && $pingInterval === null && $idleTimeout === null) {
            throw InvalidSource::because($name, 'a websocket source needs ping_interval or idle_timeout; with neither, a half-open connection is never noticed and alive() stays true.');
        }

        return new self(
            name: $name,
            driver: $driver,
            url: $url,
            endpoint: $endpoint,
            headers: self::headers($name, $config['headers'] ?? []),
            rooms: self::names($name, 'rooms', $config['rooms'] ?? []),
            roomResolver: $roomResolver,
            events: self::names($name, 'events', $config['events'] ?? []),
            publish: self::publish($name, $config['publish'] ?? null),
            dispatch: self::flag($name, 'dispatch', $config['dispatch'] ?? true),
            queueConnection: self::optionalString($name, 'queue.connection', $queue['connection'] ?? null),
            queueName: self::optionalString($name, 'queue.name', $queue['name'] ?? null),
            reconnectMin: $reconnectMin,
            reconnectMax: $reconnectMax,
            connectTimeout: self::seconds($name, 'connect_timeout', $config['connect_timeout'] ?? 15.0),
            idleTimeout: $idleTimeout === null ? null : self::seconds($name, 'idle_timeout', $idleTimeout),
            resetAfter: (float) $resetAfter,
            refusedDelay: self::seconds($name, 'reconnect.refused', $reconnect['refused'] ?? 600.0),
            pingInterval: $pingInterval,
            buffer: self::buffer($name, $config['buffer'] ?? self::DEFAULT_BUFFER),
            outletTimeout: self::seconds($name, 'outlet_timeout', $config['outlet_timeout'] ?? 5.0),
        );
    }

    /**
     * What the connector factory needs; websocket pings only for a plain
     * websocket, since Socket.IO has its own watchdog.
     */
    public function connectionSpec(): ConnectionSpec
    {
        return new ConnectionSpec(
            source: $this->name,
            url: $this->endpoint,
            headers: $this->headers,
            connectTimeout: $this->connectTimeout,
            pingInterval: $this->driver === DriverType::Websocket ? $this->pingInterval : null,
        );
    }

    /**
     * A short description for the log, for example `socketio driver`.
     */
    public function describe(): string
    {
        return $this->driver->value.' driver';
    }

    /**
     * @param  array<mixed>  $config
     */
    private static function pingInterval(string $source, array $config): ?int
    {
        if (! array_key_exists('ping_interval', $config)) {
            return self::DEFAULT_PING_INTERVAL;
        }

        $value = $config['ping_interval'];

        if ($value === null || $value === false) {
            return null;
        }

        if ((! is_int($value) && ! is_float($value)) || $value <= 0) {
            throw InvalidSource::because($source, 'ping_interval must be a positive number of seconds, or null.');
        }

        return max(1, (int) ceil($value));
    }

    private static function buffer(string $source, mixed $value): int
    {
        if (! is_int($value) || $value < 1) {
            throw InvalidSource::because($source, 'buffer must be a positive whole number of messages.');
        }

        return $value;
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function websocketUrl(string $url): string
    {
        $scheme = strtolower((string) parse_url($url, PHP_URL_SCHEME));

        if (! in_array($scheme, ['ws', 'wss'], true) || parse_url($url, PHP_URL_HOST) === null) {
            throw new InvalidArgumentException("A websocket url must use ws:// or wss://: [{$url}].");
        }

        return $url;
    }

    /**
     * @return array<string, string|list<string>>
     */
    private static function headers(string $source, mixed $headers): array
    {
        if (! is_array($headers)) {
            throw InvalidSource::because($source, 'headers must be an array of name => value.');
        }

        $valid = [];

        foreach ($headers as $header => $value) {
            if (! is_string($header) || $header === '') {
                throw InvalidSource::because($source, 'every header needs a non-empty name.');
            }

            if (is_string($value)) {
                $valid[$header] = $value;

                continue;
            }

            if (is_array($value) && array_is_list($value) && array_filter($value, is_string(...)) === $value) {
                /** @var list<string> $value */
                $valid[$header] = $value;

                continue;
            }

            throw InvalidSource::because($source, sprintf('header [%s] must be a string or a list of strings.', $header));
        }

        return $valid;
    }

    /**
     * @return list<string>
     */
    private static function names(string $source, string $key, mixed $names): array
    {
        if (! is_array($names)) {
            throw InvalidSource::because($source, sprintf('%s must be a list of names.', $key));
        }

        $valid = [];

        foreach ($names as $value) {
            if (! is_string($value) || $value === '') {
                throw InvalidSource::because($source, sprintf('every entry in %s must be a non-empty string.', $key));
            }

            if (! in_array($value, $valid, true)) {
                $valid[] = $value;
            }
        }

        return $valid;
    }

    private static function publish(string $source, mixed $publish): ?PublishTarget
    {
        if ($publish === null || $publish === false) {
            return null;
        }

        if (! is_array($publish)) {
            throw InvalidSource::because($source, 'publish must be null or an array with channel and event.');
        }

        $channel = $publish['channel'] ?? null;

        if (! is_string($channel) || $channel === '') {
            throw InvalidSource::because($source, 'publish.channel must be a non-empty string.');
        }

        $event = $publish['event'] ?? 'upstream.message';

        if (! is_string($event) || $event === '') {
            throw InvalidSource::because($source, 'publish.event must be a non-empty string.');
        }

        return new PublishTarget($channel, $event, self::optionalString($source, 'publish.app', $publish['app'] ?? null));
    }

    private static function flag(string $source, string $key, mixed $value): bool
    {
        if (! is_bool($value)) {
            throw InvalidSource::because($source, sprintf('%s must be true or false.', $key));
        }

        return $value;
    }

    private static function optionalString(string $source, string $key, mixed $value): ?string
    {
        if ($value === null || $value === '') {
            return null;
        }

        if (! is_string($value)) {
            throw InvalidSource::because($source, sprintf('%s must be a string or null.', $key));
        }

        return $value;
    }

    private static function seconds(string $source, string $key, mixed $value): float
    {
        if ((! is_int($value) && ! is_float($value)) || $value <= 0) {
            throw InvalidSource::because($source, sprintf('%s must be a positive number of seconds.', $key));
        }

        return (float) $value;
    }
}
