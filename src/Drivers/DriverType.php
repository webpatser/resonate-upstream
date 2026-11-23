<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Drivers;

/**
 * The protocols a source can speak.
 *
 * @internal
 */
enum DriverType: string
{
    /**
     * Socket.IO v4 (Engine.IO 4) over a websocket, with rooms and named events.
     */
    case SocketIo = 'socketio';

    /**
     * A plain websocket that pushes text frames.
     */
    case Websocket = 'websocket';
}
