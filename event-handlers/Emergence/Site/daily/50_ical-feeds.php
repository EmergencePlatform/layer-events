<?php

/**
 * Import every configured iCal feed once a day.
 *
 * Does the same work as POSTing to /connectors/ical/synchronize. A site with
 * no feeds is left alone. Prints one line for the container log and never
 * throws, so the other daily handlers still run.
 */

use Emergence\Connectors\iCal\Connector;
use Emergence\Connectors\Job;
use Emergence\Events\Feed;

try {
    if (!count(Feed::getAll(['limit' => 1]))) {
        echo "[ical-feeds] no feeds configured\n";
        return;
    }

    $Job = Job::create([
        'Connector' => Connector::class,
        'Config' => []
    ]);

    // entries would only pile up in memory: they are written to a file by the
    // web request path, and what matters here is in the job's saved results
    $Job->muteLog = true;

    Connector::synchronize($Job, false);

    if ($Job->Status == 'Abandoned') {
        echo "[ical-feeds] skipped: another synchronization is running\n";
        return;
    }

    $results = $Job->Results;

    // skipped events failed validation: the job's results list them as "invalid"
    printf(
        "[ical-feeds] job #%u %s: feeds=%u created=%u updated=%u deleted=%u skipped=%u errors=%u%s\n",
        $Job->ID,
        strtolower($Job->Status),
        array_sum($results['feeds']),
        $results['events']['created'],
        $results['events']['updated'],
        $results['events']['deleted'],
        count($results['invalid']),
        count($results['errors']),
        $results['errors'] ? ' ('.preg_replace('/\s+/', ' ', implode('; ', $results['errors'])).')' : ''
    );
} catch (\Throwable $e) {
    printf("[ical-feeds] failed: %s: %s\n", get_class($e), preg_replace('/\s+/', ' ', $e->getMessage()));
}
