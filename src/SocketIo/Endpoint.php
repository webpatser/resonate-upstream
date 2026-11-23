<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\SocketIo;

use InvalidArgumentException;

/**
 * Builds the websocket URL of a Socket.IO v4 server.
 *
 * @internal
 */
final class Endpoint
{
    /**
     * Turn a server address into its Engine.IO 4 websocket URL.
     *
     * `https://host` becomes `wss://host/socket.io/?EIO=4&transport=websocket`.
     * A path on the address replaces the default `/socket.io/`; query
     * parameters on the address and in $query are kept.
     *
     * @param  array<string, string>  $query
     *
     * @throws InvalidArgumentException When the address is not an http(s) or ws(s) URL.
     */
    public static function url(string $address, string $path = '/socket.io/', array $query = []): string
    {
        $parts = parse_url($address);

        if ($parts === false || ! isset($parts['host'])) {
            throw new InvalidArgumentException("Not a usable Socket.IO address: [{$address}].");
        }

        $scheme = match (strtolower($parts['scheme'] ?? '')) {
            'https', 'wss' => 'wss',
            'http', 'ws' => 'ws',
            default => throw new InvalidArgumentException("A Socket.IO address must use http(s) or ws(s): [{$address}]."),
        };

        $existing = [];
        parse_str($parts['query'] ?? '', $existing);

        $parameters = array_merge($existing, $query, ['EIO' => '4', 'transport' => 'websocket']);

        $host = str_contains($parts['host'], ':') ? '['.trim($parts['host'], '[]').']' : $parts['host'];
        $port = isset($parts['port']) ? ':'.$parts['port'] : '';
        $target = isset($parts['path']) && $parts['path'] !== '' && $parts['path'] !== '/' ? $parts['path'] : $path;

        return $scheme.'://'.$host.$port.$target.'?'.http_build_query($parameters);
    }
}
