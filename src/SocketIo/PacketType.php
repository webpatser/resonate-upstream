<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\SocketIo;

/**
 * Engine.IO 4 packet types and, inside an Engine.IO message (`4`), the
 * Socket.IO v4 packet types. The value is the frame prefix.
 *
 * @internal
 */
enum PacketType: string
{
    case Open = '0';
    case Close = '1';
    case Ping = '2';
    case Pong = '3';
    case Noop = '6';
    case Connect = '40';
    case Disconnect = '41';
    case Event = '42';
    case Ack = '43';
    case ConnectError = '44';

    /**
     * A frame the codec could not decode; see {@see Packet::$reason}.
     */
    case Invalid = 'invalid';
}
