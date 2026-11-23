<?php

declare(strict_types=1);

use Webpatser\ResonateUpstream\SocketIo\Codec;
use Webpatser\ResonateUpstream\SocketIo\Packet;
use Webpatser\ResonateUpstream\SocketIo\PacketType;

it('round trips every frame type', function (string $frame, Packet $packet): void {
    $codec = new Codec;

    expect($codec->decode($frame))->toEqual($packet)
        ->and($codec->encode($packet))->toBe($frame)
        ->and($codec->decode($codec->encode($packet)))->toEqual($packet);
})->with([
    'open' => [
        '0{"sid":"abc","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}',
        Packet::open(['sid' => 'abc', 'upgrades' => [], 'pingInterval' => 25000, 'pingTimeout' => 20000, 'maxPayload' => 1000000]),
    ],
    'close' => ['1', Packet::close()],
    'ping' => ['2', Packet::ping()],
    'pong' => ['3', Packet::pong()],
    'noop' => ['6', Packet::noop()],
    'connect' => ['40', Packet::connect()],
    'connect with payload' => ['40{"sid":"xyz"}', Packet::connect(['sid' => 'xyz'])],
    'connect to a namespace' => ['40/admin,{"token":"t"}', Packet::connect(['token' => 't'], '/admin')],
    'disconnect' => ['41', Packet::disconnect()],
    'event' => [
        '42["event",{"kind":"update","id":"4f2c","nested":{"list":[1,2.5,"x"]}}]',
        Packet::event('event', [['kind' => 'update', 'id' => '4f2c', 'nested' => ['list' => [1, 2.5, 'x']]]]),
    ],
    'event without arguments' => ['42["tick"]', Packet::event('tick')],
    'event with several arguments' => ['42["join","news"]', Packet::event('join', ['news'])],
    'event with unicode and slashes' => ["42[\"note\",\"caf\u{e9} a/b\"]", Packet::event('note', ["caf\u{e9} a/b"])],
    'event with an ack id' => ['4212["question",1]', Packet::event('question', [1], id: 12)],
    'event in a namespace' => ['42/admin,["event",true]', Packet::event('event', [true], '/admin')],
    'ack' => ['437["ok"]', Packet::ack(7, ['ok'])],
    'connect error' => ['44{"message":"Not authorized"}', Packet::connectError(['message' => 'Not authorized'])],
]);

it('decodes a connect error carrying a bare string', function (): void {
    expect((new Codec)->decode('44"Not authorized"'))
        ->toEqual(Packet::connectError(['message' => 'Not authorized']));
});

it('decodes a namespace without a payload', function (): void {
    expect((new Codec)->decode('41/admin'))->toEqual(Packet::disconnect('/admin'));
});

it('decodes a ping carrying a probe payload as a ping', function (): void {
    expect((new Codec)->decode('2probe'))->toEqual(Packet::ping());
});

it('marks frames it cannot decode as invalid instead of throwing', function (string $frame, string $reason): void {
    $packet = (new Codec)->decode($frame);

    expect($packet->type)->toBe(PacketType::Invalid)
        ->and($packet->isInvalid())->toBeTrue()
        ->and($packet->reason)->toContain($reason);
})->with([
    'empty frame' => ['', 'empty frame'],
    'unknown engine type' => ['9', 'unknown Engine.IO packet type'],
    'binary frame marker' => ['b4AAA', 'unknown Engine.IO packet type'],
    'message without socket type' => ['4', 'without a Socket.IO type'],
    'unknown socket type' => ['49', 'unknown Socket.IO packet type'],
    'binary event' => ['451-["file",{"_placeholder":true,"num":0}]', 'binary'],
    'binary ack' => ['461-0[]', 'binary'],
    'open with broken json' => ['0{"sid":', 'malformed JSON'],
    'open without a body' => ['0', 'malformed JSON'],
    'open with an array' => ['0[1,2]', 'open packet without a JSON object'],
    'connect with broken json' => ['40{sid}', 'malformed JSON'],
    'connect with a scalar' => ['40"sid"', 'connect packet without a JSON object'],
    'event with broken json' => ['42["event",{"a":}]', 'malformed JSON'],
    'event with an object' => ['42{"event":1}', 'event packet without'],
    'event with an empty array' => ['42[]', 'event packet without'],
    'event with a numeric name' => ['42[1,"x"]', 'event packet without'],
    'event without a body' => ['42', 'malformed JSON'],
    'ack without an id' => ['43["ok"]', 'ack packet without an id'],
    'ack with an object' => ['431{"a":1}', 'ack packet without an arguments array'],
    'connect error with a list' => ['44[1]', 'connect error packet without a JSON object'],
    'overlong ack id' => ['421234567890123456789["e"]', 'acknowledgement id is too long'],
]);

it('refuses to encode an invalid packet', function (): void {
    (new Codec)->encode(Packet::invalid('nope'));
})->throws(InvalidArgumentException::class);

it('throws on a payload that has no JSON representation', function (): void {
    (new Codec)->encode(Packet::event('join', ["\xB1\x31"]));
})->throws(JsonException::class);
