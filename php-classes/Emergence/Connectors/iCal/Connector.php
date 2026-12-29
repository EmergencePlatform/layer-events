<?php

namespace Emergence\Connectors\iCal;

use Emergence\Events\Feed;
use Emergence\Events\FeedEvent;
use Emergence\Connectors\IJob;
use intouch\ical\iCal;

class Connector extends \Emergence\Connectors\AbstractConnector implements \Emergence\Connectors\ISynchronize
{
    public static $title = 'iCal Feeds';
    public static $connectorId = 'ical';

    public static function synchronize(IJob $Job, $pretend = true)
    {
        if ($Job->Status != 'Pending' && $Job->Status != 'Completed') {
            return static::throwError('Cannot execute job, status is not Pending or Complete');
        }

        // two runs at once would each delete the events the other just imported
        if (!$pretend && !static::acquireLock()) {
            $Job->Status = 'Abandoned';
            $Job->warning('Another iCal synchronization is already running');

            return false;
        }

        try {
            return static::synchronizeFeeds($Job, $pretend);
        } finally {
            if (!$pretend) {
                static::releaseLock();
            }
        }
    }

    protected static function synchronizeFeeds(IJob $Job, $pretend)
    {
        // update job status
        $Job->Status = 'Pending';

        if (!$pretend) {
            $Job->save();
        }

        // init results struct
        $results = array(
            'feeds' => array(
                'synchronized' => 0
                ,'failed' => 0
            )
            ,'events' => array(
                'analyzed' => 0
                ,'created' => 0
                ,'updated' => 0
                ,'deleted' => 0
                ,'skipped' => 0
            )
            ,'errors' => array()
            // one message per event that failed validation (events.skipped
            // only counts those before their feed's MinimumDate)
            ,'invalid' => array()
        );

        // uncap execution time
        set_time_limit(0);
        $now = time();

        // compile course upload data
        foreach (Feed::getAll() AS $Feed) {
            // one broken feed must not keep the others from synchronizing
            try {
                static::synchronizeFeed($Feed, $Job, $pretend, $now, $results['events'], $results['invalid']);
                $results['feeds']['synchronized']++;
            } catch (\Throwable $e) {
                // identify the feed by ID only: feed links can carry access tokens
                $error = sprintf('feed #%u: %s: %s', $Feed->ID, get_class($e), $e->getMessage());

                $Job->error($error);
                $results['errors'][] = $error;
                $results['feeds']['failed']++;
            }
        }


        // save job results
        $success = $results['feeds']['failed'] == 0;
        $Job->Status = $success ? 'Completed' : 'Failed';
        $Job->Results = $results;

        if (!$pretend) {
            $Job->save();
        }

        return $success;
    }

    protected static function synchronizeFeed(Feed $Feed, IJob $Job, $pretend, $now, array &$counts, array &$invalid)
    {
        $ics = new iCal($Feed->Link);

        // calendar info is only set once END:VCALENDAR has been read, so an
        // unreachable, truncated or non-calendar response stops here instead
        // of looking like an empty calendar and deleting the feed's events
        if (!$ics->getCalendarInfo()) {
            throw new \RuntimeException('link did not return a complete iCalendar document');
        }

        // records still in the feed but not updated because they'd be invalid
        $keepIds = array(0);

        foreach ($ics->getEvents() AS $icsEvent) {
            if ($Feed->MinimumDate && $Feed->MinimumDate > $icsEvent->getStart()) {
                $counts['skipped']++;
                continue;
            }

            $counts['analyzed']++;

            $icsId = $icsEvent->getUID();
            if ($recurrenceId = $icsEvent->getProperty('recurrence-id')) {
                $icsId .= '+'.$recurrenceId;
            }

            // try to get existing
            if (!$Event = FeedEvent::getByUID($icsId)) {
                $Event = FeedEvent::create(array(
                    'UID' => $icsId
                ));
            }

            $description = trim((string) $icsEvent->getDescription());
            $location = trim((string) $icsEvent->getLocation());

            $Event->setFields(array(
                'Title' => $icsEvent->getSummary()
                ,'Description' => $description ? $description : null
                ,'Location' => $location ? $location : null
                ,'StartTime' => $icsEvent->getStart()
                ,'EndTime' => $icsEvent->getEnd()
                ,'FeedID' => $Feed->ID
                ,'Imported' => $now
            ));

            $logEntry = $Job->logRecordDelta($Event, array(
                'messageRenderer' => function($logEntry) {
                    if ($logEntry['action'] == 'create') {
                        return "Created new event: {$logEntry['record']->Title}";
                    } else {
                        return "Updated event #{$logEntry['record']->ID}: {$logEntry['record']->Title}";
                    }
                }
                ,'ignoreFields' => array('Imported')
                ,'valueRenderers' => array(
                    'StartTime' => function($value) {
                        return date('Y-m-d H:i:s', $value);
                    }
                    ,'EndTime' => function($value) {
                        return date('Y-m-d H:i:s', $value);
                    }
                )
            ));

            // null when nothing changed
            $action = $logEntry ? $logEntry['action'] : null;

            if (!$pretend) {
                // one invalid event must not keep the others from synchronizing
                try {
                    $Event->save();
                } catch (\RecordValidationException $e) {
                    $error = sprintf(
                        'feed #%u: skipped invalid event "%s" (UID %s): %s',
                        $Feed->ID,
                        $Event->Title,
                        $Event->UID,
                        json_encode($Event->validationErrors)
                    );

                    $Job->warning($error);
                    $invalid[] = $error;
                    $keepIds[] = (int) $Event->ID;
                    continue;
                }
            }

            if ($action == 'create') {
                $counts['created']++;
            } elseif ($action == 'update') {
                $counts['updated']++;
            }
        }

        if (!$pretend) {
            // delete events that came from this feed but weren't included this time
            \DB::nonQuery('DELETE FROM `%s` WHERE FeedID = %u AND Imported != "%s" AND ID NOT IN (%s)', array(FeedEvent::$tableName, $Feed->ID, date('Y-m-d H:i:s', $now), implode(',', $keepIds)));

            $counts['deleted'] += \DB::affectedRows();
        }
    }

    protected static function getLockName()
    {
        // lock names are shared by every database on the server
        return 'ical-synchronize:'.md5((string) \DB::oneValue('SELECT DATABASE()'));
    }

    protected static function acquireLock()
    {
        return \DB::oneValue('SELECT GET_LOCK("%s", 0)', static::getLockName()) == 1;
    }

    protected static function releaseLock()
    {
        \DB::oneValue('SELECT RELEASE_LOCK("%s")', static::getLockName());
    }
}
