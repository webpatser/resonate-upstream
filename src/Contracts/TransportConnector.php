<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Contracts;

use Fledge\Async\Cancellation;
use Webpatser\ResonateUpstream\Transport\ConnectFailed;

/**
 * Opens a fresh transport to one fixed endpoint, once per (re)connect.
 */
interface TransportConnector
{
    /**
     * Open a new connection.
     *
     * @param  Cancellation|null  $cancellation  Aborts a connect in progress.
     *
     * @throws ConnectFailed When the connection cannot be opened or was cancelled.
     */
    public function connect(?Cancellation $cancellation = null): Transport;
}
