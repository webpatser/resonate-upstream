<?php

declare(strict_types=1);

use Webpatser\ResonateUpstream\Contracts\Transport;
use Webpatser\ResonateUpstream\Contracts\TransportConnector;

const FRAMEWORK_FREE_PATHS = [
    'src/SocketIo',
    'src/Transport',
    'src/Testing',
    'src/Contracts/Transport.php',
    'src/Contracts/TransportConnector.php',
];

const FORBIDDEN_PREFIXES = ['Illuminate\\', 'Laravel\\', 'Webpatser\\Resonate\\'];

arch('the Socket.IO client and the transports do not use Laravel')
    ->expect([
        'Webpatser\ResonateUpstream\SocketIo',
        'Webpatser\ResonateUpstream\Transport',
        'Webpatser\ResonateUpstream\Testing',
        Transport::class,
        TransportConnector::class,
    ])
    ->not->toUse(['Illuminate', 'Laravel', 'Orchestra']);

it('keeps the Socket.IO client and the transports free of Laravel and Resonate', function (): void {
    $root = dirname(__DIR__, 2);
    $files = [];

    foreach (FRAMEWORK_FREE_PATHS as $path) {
        $absolute = $root.'/'.$path;

        if (is_file($absolute)) {
            $files[] = $absolute;

            continue;
        }

        $iterator = new RecursiveIteratorIterator(new RecursiveDirectoryIterator($absolute, FilesystemIterator::SKIP_DOTS));

        foreach ($iterator as $file) {
            if ($file instanceof SplFileInfo && $file->getExtension() === 'php') {
                $files[] = $file->getPathname();
            }
        }
    }

    expect(count($files))->toBeGreaterThan(10);

    $violations = [];

    foreach ($files as $file) {
        foreach (forbiddenReferences((string) file_get_contents($file), FORBIDDEN_PREFIXES) as $name) {
            $violations[] = substr($file, strlen($root) + 1).': '.$name;
        }
    }

    expect($violations)->toBe([]);
});

const PUBLIC_API = [
    'UpstreamPlugin',
    'UpstreamServiceProvider',
    'UpstreamStatus',
    'Events\\UpstreamMessageReceived',
    'Events\\UpstreamConnected',
    'Contracts\\RoomResolver',
    'Contracts\\ConnectorFactory',
    'Contracts\\Transport',
    'Contracts\\TransportConnector',
    'Console\\ListenCommand',
    'Testing\\FakeTransport',
    'Testing\\FakeConnector',
    'Testing\\FakeConnectorFactory',
    'Transport\\ConnectionSpec',
    'Transport\\ConnectFailed',
    'Transport\\ReceiveTimedOut',
    'Transport\\TransportClosed',
    'Transport\\TransportException',
];

/**
 * Public classes whose constructor (and, for a command, handle()) the
 * container calls; those arguments are not part of the public API.
 */
const CONTAINER_BUILT = ['UpstreamPlugin', 'UpstreamStatus', 'UpstreamServiceProvider', 'Console\\ListenCommand'];

it('uses no internal type in the public signatures of the public API', function (): void {
    $wrong = [];

    foreach (PUBLIC_API as $relative) {
        $class = new ReflectionClass('Webpatser\\ResonateUpstream\\'.$relative);

        foreach ($class->getMethods(ReflectionMethod::IS_PUBLIC) as $method) {
            if ($method->getDeclaringClass()->getName() !== $class->getName()
                || str_contains((string) $method->getDocComment(), '@internal')
                || (($method->isConstructor() || $method->getName() === 'handle') && in_array($relative, CONTAINER_BUILT, true))) {
                continue;
            }

            $types = array_map(static fn (ReflectionParameter $parameter): ?ReflectionType => $parameter->getType(), $method->getParameters());
            $types[] = $method->getReturnType();

            foreach ($types as $type) {
                foreach (typeNames($type) as $name) {
                    if (str_starts_with($name, 'Webpatser\\ResonateUpstream\\')
                        && str_contains((string) new ReflectionClass($name)->getDocComment(), '@internal')) {
                        $wrong[] = $relative.'::'.$method->getName().' uses '.$name;
                    }
                }
            }
        }
    }

    expect($wrong)->toBe([]);
});

/**
 * @return list<string>
 */
function typeNames(?ReflectionType $type): array
{
    if ($type instanceof ReflectionNamedType) {
        return $type->isBuiltin() ? [] : [$type->getName()];
    }

    if ($type instanceof ReflectionUnionType || $type instanceof ReflectionIntersectionType) {
        return array_merge(...array_map(typeNames(...), $type->getTypes()));
    }

    return [];
}

it('marks everything outside the public API as internal', function (): void {
    $public = PUBLIC_API;

    $src = dirname(__DIR__, 2).'/src';
    $wrong = [];

    foreach (new RecursiveIteratorIterator(new RecursiveDirectoryIterator($src, FilesystemIterator::SKIP_DOTS)) as $file) {
        if (! $file instanceof SplFileInfo || $file->getExtension() !== 'php') {
            continue;
        }

        $relative = str_replace(['/', '.php'], ['\\', ''], substr($file->getPathname(), strlen($src) + 1));
        $class = 'Webpatser\\ResonateUpstream\\'.$relative;
        $internal = str_contains((string) new ReflectionClass($class)->getDocComment(), '@internal');

        if ($internal === in_array($relative, $public, true)) {
            $wrong[] = $relative.($internal ? ' is public API but marked @internal' : ' is not public API but lacks @internal');
        }
    }

    expect($wrong)->toBe([]);
});

it('detects forbidden references in imports and in code', function (): void {
    $source = <<<'PHP'
        <?php
        namespace Webpatser\ResonateUpstream\SocketIo;
        use Webpatser\Resonate\Plugins\PluginContext;
        use Webpatser\ResonateUpstream\Contracts\Transport;
        use Fledge\Async\Cancellation;
        $x = \Illuminate\Support\Facades\Log::info('x');
        PHP;

    expect(forbiddenReferences($source, FORBIDDEN_PREFIXES))->toBe([
        'Webpatser\Resonate\Plugins\PluginContext',
        'Illuminate\Support\Facades\Log',
    ]);
});
