<?php

declare(strict_types=1);

namespace Keboola\Db\ImportExport\Backend\Bigquery;

use Google\Cloud\BigQuery\Exception\JobException;
use Google\Cloud\Core\Exception\ServiceException;
use Keboola\Db\Import\Exception;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionAwareImportColumn;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionRangeColumn;
use Throwable;

class BigqueryException extends Exception
{
    private const MAX_MESSAGES_IN_ERROR_MESSAGE = 10;

    private const RESOURCES_EXCEEDED_MESSAGE = 'Reduce the loaded volume, apply retention on the destination '
        . 'table, or use an append-only load.';

    private const TOO_MANY_PARTITIONS_MESSAGE = 'A single load touches too many partitions of the destination '
        . 'table. Use coarser partitioning (e.g. by month), a different partition column, or split the load.';

    private const TABLE_PARTITION_LIMIT_MESSAGE = 'The load would take the destination table over the BigQuery '
        . 'limit of partitions per table. Use a coarser partitioning (for example by month instead of by day, or '
        . 'by year instead of by month), or a larger range interval.';

    public static function covertException(JobException|ServiceException $e): Throwable
    {
        if ($e instanceof ServiceException) {
            if (preg_match('/.*Required field .+ cannot be null.*/m', $e->getMessage(), $output_array) === 1) {
                return new BigqueryInputDataException($e->getMessage());
            }
            if (preg_match('/Bad \w+ value/m', $e->getMessage()) === 1) {
                return new BigqueryInputDataException($e->getMessage());
            }
            // customer can drop `_timestamp` in their own GCP project; any other missing column is our bug
            if (preg_match('/Column `?_timestamp`? is not present in table/', $e->getMessage()) === 1) {
                return new BigqueryInputDataException(self::extractErrorMessage($e->getMessage()), 0, $e);
            }
            if (self::isTablePartitionLimitError($e->getMessage())) {
                return new BigqueryInputDataException(
                    self::extractErrorMessage($e->getMessage()) . ' ' . self::TABLE_PARTITION_LIMIT_MESSAGE,
                    0,
                    $e,
                );
            }
            if (self::isResourcesExceededError($e->getMessage())) {
                return new BigqueryResourcesExceededException(
                    self::extractErrorMessage($e->getMessage()) . ' ' . self::RESOURCES_EXCEEDED_MESSAGE,
                    0,
                    $e,
                );
            }
            $message = self::extractErrorMessage($e->getMessage());
            if (self::isTooManyPartitionsError($message)) {
                return new BigqueryInputDataException(
                    $message . ' ' . self::TOO_MANY_PARTITIONS_MESSAGE,
                    0,
                    $e,
                );
            }
            // the cause stays reachable so the driver can still classify a 401 or a policy-tag denial
            return new self($e->getMessage(), 0, $e);
        }
        return $e;
    }

    /**
     * @param array{
     *     status: array{
     *         errorResult?: array{message: string},
     *         errors?: array<int, array{message: string, reason: string}>,
     *     },
     *     jobReference: array{jobId: string},
     * } $jobInfo
     */
    public static function createExceptionFromJobResult(array $jobInfo): Throwable
    {
        $errorMessage = $jobInfo['status']['errorResult']['message'] ?? 'Unknown error';
        $jobErrors = $jobInfo['status']['errors'] ?? [];

        // detecting missing required column. Record with `Required column value is missing` substring contains
        // much better information for enduser
        foreach ($jobErrors as $error) {
            if (str_contains($error['message'], 'Required column value is missing')) {
                $errorMessage = $error['message'];
                return new BigqueryInputDataException($errorMessage);
            }
        }

        $filteredJobErrors = array_filter(
            $jobErrors,
            function ($error) use ($jobInfo) {
                // the errorResult is the first in list of errors as well
                return $error['message'] !== ($jobInfo['status']['errorResult']['message'] ?? '');
            },
        );
        $countOfErrors = count($filteredJobErrors);
        $parsingErrors = array_filter(
            $filteredJobErrors,
            function ($error) {
                return self::isUserError($error['message'], $error['reason']);
            },
        );
        if (count($parsingErrors) > 0) {
            // filter parsing errors
            $areExtraErrors = count($parsingErrors) !== $countOfErrors;
            return new BigqueryInputDataException(
                self::getErrorMessageForErrorList($parsingErrors, $areExtraErrors, $jobInfo['jobReference']['jobId']),
            );
        }

        foreach ([$errorMessage, ...array_column($jobErrors, 'message')] as $message) {
            if (self::isTablePartitionLimitError($message)) {
                return new BigqueryInputDataException(sprintf(
                    '%s %s For more information check job "%s" in Google Cloud Console.',
                    $message,
                    self::TABLE_PARTITION_LIMIT_MESSAGE,
                    $jobInfo['jobReference']['jobId'],
                ));
            }
        }

        // last resort: the per-row parse errors above are more actionable, so they keep precedence
        foreach ($jobErrors as $error) {
            if (self::isResourcesExceededError($error['message'])
                || (array_key_exists('reason', $error) && $error['reason'] === 'resourcesExceeded')
            ) {
                return new BigqueryResourcesExceededException(sprintf(
                    '%s %s For more information check job "%s" in Google Cloud Console.',
                    $error['message'],
                    self::RESOURCES_EXCEEDED_MESSAGE,
                    $jobInfo['jobReference']['jobId'],
                ));
            }
        }

        // errorResult alone is enough, `errors` is optional
        $messages = [$errorMessage, ...array_column($jobErrors, 'message')];
        foreach ($messages as $message) {
            if (self::isTooManyPartitionsError($message)) {
                return new BigqueryInputDataException(sprintf(
                    '%s %s For more information check job "%s" in Google Cloud Console.',
                    $message,
                    self::TOO_MANY_PARTITIONS_MESSAGE,
                    $jobInfo['jobReference']['jobId'],
                ));
            }
        }

        return new self($errorMessage);
    }

    public static function createTablePartitionLimitException(
        int $partitionCount,
        PartitionRangeColumn $column,
    ): BigqueryInputDataException {
        $advice = match ($column->granularity) {
            PartitionAwareImportColumn::GRANULARITY_HOUR => 'Partition the table by DAY instead of HOUR.',
            PartitionAwareImportColumn::GRANULARITY_DAY => 'Partition the table by MONTH instead of DAY.',
            PartitionAwareImportColumn::GRANULARITY_MONTH => 'Partition the table by YEAR instead of MONTH.',
            PartitionAwareImportColumn::GRANULARITY_YEAR => 'Use a different partition column.',
            null => sprintf('Use a range interval larger than %d.', $column->rangeInterval),
        };

        return new BigqueryInputDataException(sprintf(
            'The load holds %d partitions, BigQuery allows %d partitions in one table. %s',
            $partitionCount,
            BigqueryImportOptions::MAX_PARTITIONS_PER_TABLE,
            $advice,
        ));
    }

    /**
     * ServiceException carries the raw JSON response body, the human sentence is in `error.message`.
     */
    private static function extractErrorMessage(string $message): string
    {
        $decoded = json_decode($message, true);
        if (is_array($decoded)
            && is_array($decoded['error'] ?? null)
            && is_string($decoded['error']['message'] ?? null)
            && $decoded['error']['message'] !== ''
        ) {
            return $decoded['error']['message'];
        }

        return $message;
    }

    private static function isResourcesExceededError(string $message): bool
    {
        return str_contains($message, 'resourcesExceeded')
            || str_contains($message, 'maximum disk and memory limit available for shuffle operations');
    }

    public static function isTooManyPartitionsError(string $message): bool
    {
        return str_contains($message, 'Too many partitions produced by query');
    }

    public static function isTablePartitionLimitError(string $message): bool
    {
        return preg_match('/will have \d+ partitions when the job finishes, exceeding limit \d+/', $message) === 1;
    }

    private static function isUserError(string $message, string $reason): bool
    {
        if (str_contains($message, 'Required column value is missing')) {
            return true;
        }
        if (str_contains($message, 'Could not parse')) {
            return true;
        }
        // per-row read error naming the column and the value; file-access failures carry neither
        if (preg_match('/column_name: .+ value: /', $message) === 1) {
            return true;
        }
        // per-row CSV structural/parsing errors pointing to a row or line offset in the input file;
        // file-access and infrastructure failures carry no row or line position
        if (preg_match('/(?:row|line) starting at position:\s*\d+/', $message) === 1) {
            return true;
        }
        if (preg_match('/line_number: \d+ byte_offset_to_start_of_line: \d+/', $message) === 1) {
            return true;
        }
        return false;
    }

    /**
     * @param array<int, array{message: string, reason: string}> $parsingErrors
     */
    private static function getErrorMessageForErrorList(
        array $parsingErrors,
        bool $areExtraErrors,
        string $jobId,
    ): string {
        $count = count($parsingErrors);
        if ($count > self::MAX_MESSAGES_IN_ERROR_MESSAGE) {
            return sprintf(
                '%s' . PHP_EOL . 'There were %d errors during the import, only the first one is shown. '
                . 'For more information check job "%s" in Google Cloud Console.',
                array_values($parsingErrors)[0]['message'],
                $count,
                $jobId,
            );
        }

        $messages = array_map(
            function ($error): string {
                return $error['message'];
            },
            $parsingErrors,
        );
        $message = implode(
            PHP_EOL,
            $messages,
        );
        if ($areExtraErrors) {
            $message .= PHP_EOL . sprintf(
                'There were additional errors during the import. For more information check job "%s"'
                . 'in Google Cloud Console.',
                $jobId,
            );
        }

        return $message;
    }
}
