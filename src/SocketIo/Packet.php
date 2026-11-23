<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\SocketIo;

/**
 * One decoded Engine.IO / Socket.IO packet.
 *
 * @internal
 */
final readonly class Packet
{
    /**
     * @param  array<string, mixed>  $data  JSON object of an open, connect or connect-error packet.
     * @param  string|null  $event  Event name of an event packet.
     * @param  list<mixed>  $arguments  Event arguments after the name, or the arguments of an ack.
     * @param  string  $namespace  Socket.IO namespace, `/` by default.
     * @param  int|null  $id  Acknowledgement id of an event or ack packet.
     * @param  string|null  $reason  Why an invalid frame could not be decoded.
     */
    public function __construct(
        public PacketType $type,
        public array $data = [],
        public ?string $event = null,
        public array $arguments = [],
        public string $namespace = '/',
        public ?int $id = null,
        public ?string $reason = null,
    ) {}

    /**
     * @param  array<string, mixed>  $data
     */
    public static function open(array $data): self
    {
        return new self(PacketType::Open, data: $data);
    }

    public static function close(): self
    {
        return new self(PacketType::Close);
    }

    public static function ping(): self
    {
        return new self(PacketType::Ping);
    }

    public static function pong(): self
    {
        return new self(PacketType::Pong);
    }

    public static function noop(): self
    {
        return new self(PacketType::Noop);
    }

    /**
     * @param  array<string, mixed>  $data  Auth payload when sent, `{sid}` when received.
     */
    public static function connect(array $data = [], string $namespace = '/'): self
    {
        return new self(PacketType::Connect, data: $data, namespace: $namespace);
    }

    public static function disconnect(string $namespace = '/'): self
    {
        return new self(PacketType::Disconnect, namespace: $namespace);
    }

    /**
     * @param  list<mixed>  $arguments
     */
    public static function event(string $event, array $arguments = [], string $namespace = '/', ?int $id = null): self
    {
        return new self(PacketType::Event, event: $event, arguments: $arguments, namespace: $namespace, id: $id);
    }

    /**
     * @param  list<mixed>  $arguments
     */
    public static function ack(int $id, array $arguments = [], string $namespace = '/'): self
    {
        return new self(PacketType::Ack, arguments: $arguments, namespace: $namespace, id: $id);
    }

    /**
     * @param  array<string, mixed>  $data
     */
    public static function connectError(array $data, string $namespace = '/'): self
    {
        return new self(PacketType::ConnectError, data: $data, namespace: $namespace);
    }

    public static function invalid(string $reason): self
    {
        return new self(PacketType::Invalid, reason: $reason);
    }

    public function isInvalid(): bool
    {
        return $this->type === PacketType::Invalid;
    }
}
