<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Transport;

/**
 * A frame could not be sent because the connection is gone.
 */
final class TransportClosed extends TransportException {}
