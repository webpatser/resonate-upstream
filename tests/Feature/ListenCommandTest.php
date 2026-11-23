<?php

declare(strict_types=1);

use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Queue;
use Webpatser\ResonateUpstream\State\Ownership;
use Webpatser\ResonateUpstream\Testing\FakeConnector;
use Webpatser\ResonateUpstream\Testing\FakeTransport;
use Webpatser\ResonateUpstream\UpstreamStatus;

/**
 * The JSON objects among the command's output lines.
 *
 * @return list<array<string, mixed>>
 */
function jsonLines(string $output): array
{
    $lines = [];

    foreach (explode("\n", $output) as $line) {
        $decoded = json_decode(trim($line), true);

        if (is_array($decoded)) {
            $lines[] = $decoded;
        }
    }

    return $lines;
}

it('prints every message as one JSON line and writes nothing', function (): void {
    Queue::fake();
    $transport = FakeTransport::withHandshake()->push('42["update",{"id":1}]', '42["ignored",{}]', '42["update","two"]');
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector($transport)]);

    $exitCode = Artisan::call('resonate-upstream:listen', [
        'source' => 'alpha',
        '--dump' => true,
        '--rooms' => 'extra, lobby,',
        '--duration' => '0.1',
    ]);

    $lines = jsonLines(Artisan::output());

    expect($exitCode)->toBe(0)
        ->and($lines)->toHaveCount(2)
        ->and($lines[0]['source'])->toBe('alpha')
        ->and($lines[0]['event'])->toBe('update')
        ->and($lines[0]['payload'])->toBe(['id' => 1])
        ->and($lines[0]['arguments'])->toBe([['id' => 1]])
        ->and($lines[0]['time'])->toBeString()
        ->and($lines[1]['payload'])->toBe('two')
        ->and($transport->sent())->toBe(['40', '42["join","lobby"]', '42["join","extra"]'])
        ->and($transport->isClosed())->toBeTrue()
        ->and(app(Ownership::class)->current('alpha'))->toBeNull()
        ->and(UpstreamStatus::alive('alpha'))->toBeFalse()
        ->and(cache()->has('resonate-upstream:alpha:owner'))->toBeFalse();

    Queue::assertNothingPushed();
});

it('prints a readable line per message without --dump', function (): void {
    $transport = FakeTransport::withHandshake()->push('42["update",{"id":1}]');
    upstream(['alpha' => sourceConfig()], ['alpha' => new FakeConnector($transport)]);

    Artisan::call('resonate-upstream:listen', ['source' => 'alpha', '--duration' => '0.1']);

    expect(Artisan::output())->toMatch('/\d{4}-\d\d-\d\dT[^ ]+  update  \{"id":1\}/');
});

it('fails for an unknown or invalid source', function (): void {
    $factory = upstream(['broken' => sourceConfig(['driver' => 'mqtt']), 'alpha' => sourceConfig()]);

    expect(Artisan::call('resonate-upstream:listen', ['source' => 'missing']))->toBe(1)
        ->and(Artisan::output())->toContain('No upstream source [missing]')
        ->and(Artisan::call('resonate-upstream:listen', ['source' => 'broken']))->toBe(1)
        ->and(Artisan::output())->toContain('unknown driver [mqtt]')
        ->and(Artisan::call('resonate-upstream:listen', ['source' => 'alpha', '--duration' => 'soon']))->toBe(1)
        ->and(Artisan::output())->toContain('--duration must be a positive number')
        ->and($factory->requested())->toBe([]);
});
