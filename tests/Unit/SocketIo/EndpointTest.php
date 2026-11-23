<?php

declare(strict_types=1);

use Webpatser\ResonateUpstream\SocketIo\Endpoint;

it('builds the Engine.IO 4 websocket url', function (string $address, string $expected): void {
    expect(Endpoint::url($address))->toBe($expected);
})->with([
    'https' => ['https://socket.example.com', 'wss://socket.example.com/socket.io/?EIO=4&transport=websocket'],
    'http with port' => ['http://localhost:3000/', 'ws://localhost:3000/socket.io/?EIO=4&transport=websocket'],
    'wss with own path' => ['wss://example.com/realtime/', 'wss://example.com/realtime/?EIO=4&transport=websocket'],
    'existing query kept' => ['https://example.com?token=abc', 'wss://example.com/socket.io/?token=abc&EIO=4&transport=websocket'],
]);

it('adds extra query parameters', function (): void {
    expect(Endpoint::url('https://example.com', query: ['lang' => 'en']))
        ->toBe('wss://example.com/socket.io/?lang=en&EIO=4&transport=websocket');
});

it('rejects addresses that are not http or websocket urls', function (string $address): void {
    Endpoint::url($address);
})->with([
    'no scheme' => ['example.com'],
    'ftp' => ['ftp://example.com'],
])->throws(InvalidArgumentException::class);
