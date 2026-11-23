<?php

declare(strict_types=1);

namespace Webpatser\ResonateUpstream\Transport;

use RuntimeException;

/**
 * Base class for every transport failure.
 */
abstract class TransportException extends RuntimeException {}
