<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\SocketIo;

use InvalidArgumentException;
use JsonException;

/**
 * Encodes and decodes Engine.IO 4 / Socket.IO v4 text frames.
 *
 * Pure: no I/O, no state. decode() never throws; a frame it cannot make sense
 * of (malformed JSON, an unknown type, binary attachments) comes back as a
 * {@see PacketType::Invalid} packet carrying the reason.
 *
 * @internal
 */
final class Codec
{
    private const int JSON_FLAGS = JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION;

    private const int MAX_ID_DIGITS = 18;

    public function decode(string $frame): Packet
    {
        try {
            return $this->decodeFrame($frame);
        } catch (JsonException $e) {
            return Packet::invalid('malformed JSON: '.$e->getMessage());
        }
    }

    /**
     * Encode a packet as a text frame.
     *
     * @throws InvalidArgumentException When asked to encode an invalid packet.
     * @throws JsonException When the payload cannot be represented as JSON.
     */
    public function encode(Packet $packet): string
    {
        return match ($packet->type) {
            PacketType::Open => '0'.$this->jsonObject($packet->data),
            PacketType::Close => '1',
            PacketType::Ping => '2',
            PacketType::Pong => '3',
            PacketType::Noop => '6',
            PacketType::Connect => $this->socket('0', $packet, $packet->data === [] ? '' : $this->jsonObject($packet->data)),
            PacketType::Disconnect => $this->socket('1', $packet, ''),
            PacketType::Event => $this->socket('2', $packet, $this->json([(string) $packet->event, ...$packet->arguments])),
            PacketType::Ack => $this->socket('3', $packet, $this->json($packet->arguments)),
            PacketType::ConnectError => $this->socket('4', $packet, $this->jsonObject($packet->data)),
            PacketType::Invalid => throw new InvalidArgumentException('An invalid packet cannot be encoded.'),
        };
    }

    /**
     * @throws JsonException
     */
    private function decodeFrame(string $frame): Packet
    {
        if ($frame === '') {
            return Packet::invalid('empty frame');
        }

        $rest = substr($frame, 1);

        return match ($frame[0]) {
            '0' => $this->decodeOpen($rest),
            '1' => Packet::close(),
            '2' => Packet::ping(),
            '3' => Packet::pong(),
            '4' => $this->decodeSocket($rest),
            '6' => Packet::noop(),
            default => Packet::invalid(sprintf('unknown Engine.IO packet type [%s]', $frame[0])),
        };
    }

    /**
     * @throws JsonException
     */
    private function decodeOpen(string $body): Packet
    {
        $data = $this->object($this->decodeJson($body));

        return $data === null ? Packet::invalid('open packet without a JSON object') : Packet::open($data);
    }

    /**
     * @throws JsonException
     */
    private function decodeSocket(string $rest): Packet
    {
        if ($rest === '') {
            return Packet::invalid('message packet without a Socket.IO type');
        }

        $type = $rest[0];
        [$namespace, $body] = $this->splitNamespace(substr($rest, 1));
        $split = $this->splitId($body);

        if ($split === null) {
            return Packet::invalid('acknowledgement id is too long');
        }

        [$id, $body] = $split;

        return match ($type) {
            '0' => $this->decodeConnect($namespace, $body),
            '1' => Packet::disconnect($namespace),
            '2' => $this->decodeEvent($namespace, $id, $body),
            '3' => $this->decodeAck($namespace, $id, $body),
            '4' => $this->decodeConnectError($namespace, $body),
            '5', '6' => Packet::invalid('binary Socket.IO packets are not supported'),
            default => Packet::invalid(sprintf('unknown Socket.IO packet type [%s]', $type)),
        };
    }

    /**
     * @throws JsonException
     */
    private function decodeConnect(string $namespace, string $body): Packet
    {
        if ($body === '') {
            return Packet::connect([], $namespace);
        }

        $data = $this->object($this->decodeJson($body));

        return $data === null ? Packet::invalid('connect packet without a JSON object') : Packet::connect($data, $namespace);
    }

    /**
     * @throws JsonException
     */
    private function decodeEvent(string $namespace, ?int $id, string $body): Packet
    {
        $payload = $this->decodeJson($body);

        if (! is_array($payload) || $payload === [] || ! array_is_list($payload) || ! is_string($payload[0])) {
            return Packet::invalid('event packet without a [name, ...arguments] array');
        }

        return Packet::event($payload[0], array_slice($payload, 1), $namespace, $id);
    }

    /**
     * @throws JsonException
     */
    private function decodeAck(string $namespace, ?int $id, string $body): Packet
    {
        if ($id === null) {
            return Packet::invalid('ack packet without an id');
        }

        $payload = $this->decodeJson($body);

        if (! is_array($payload) || ! array_is_list($payload)) {
            return Packet::invalid('ack packet without an arguments array');
        }

        return Packet::ack($id, $payload, $namespace);
    }

    /**
     * @throws JsonException
     */
    private function decodeConnectError(string $namespace, string $body): Packet
    {
        $payload = $this->decodeJson($body);

        if (is_string($payload)) {
            return Packet::connectError(['message' => $payload], $namespace);
        }

        $data = $this->object($payload);

        return $data === null ? Packet::invalid('connect error packet without a JSON object') : Packet::connectError($data, $namespace);
    }

    /**
     * @return array{0: string, 1: string} Namespace and the remaining body.
     */
    private function splitNamespace(string $body): array
    {
        if (! str_starts_with($body, '/')) {
            return ['/', $body];
        }

        $comma = strpos($body, ',');

        if ($comma === false) {
            return [$body, ''];
        }

        return [substr($body, 0, $comma), substr($body, $comma + 1)];
    }

    /**
     * @return array{0: int|null, 1: string}|null Ack id and the remaining body, null when the id overflows.
     */
    private function splitId(string $body): ?array
    {
        $length = strspn($body, '0123456789');

        if ($length === 0) {
            return [null, $body];
        }

        if ($length > self::MAX_ID_DIGITS) {
            return null;
        }

        return [(int) substr($body, 0, $length), substr($body, $length)];
    }

    /**
     * @throws JsonException
     */
    private function decodeJson(string $text): mixed
    {
        return json_decode($text, true, 512, JSON_THROW_ON_ERROR | JSON_BIGINT_AS_STRING);
    }

    /**
     * A decoded JSON object as an array with string keys, or null for anything else.
     *
     * @return array<string, mixed>|null
     */
    private function object(mixed $value): ?array
    {
        if (! is_array($value) || ($value !== [] && array_is_list($value))) {
            return null;
        }

        $object = [];

        foreach ($value as $key => $item) {
            $object[(string) $key] = $item;
        }

        return $object;
    }

    private function socket(string $type, Packet $packet, string $payload): string
    {
        $namespace = $packet->namespace === '/' || $packet->namespace === '' ? '' : $packet->namespace.',';

        return '4'.$type.$namespace.($packet->id ?? '').$payload;
    }

    /**
     * @param  array<string, mixed>  $data
     *
     * @throws JsonException
     */
    private function jsonObject(array $data): string
    {
        return $this->json((object) $data);
    }

    /**
     * @throws JsonException
     */
    private function json(mixed $value): string
    {
        return json_encode($value, self::JSON_FLAGS | JSON_THROW_ON_ERROR);
    }
}
