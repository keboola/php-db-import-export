<?php

declare(strict_types=1);

namespace Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable;

use Keboola\Datatype\Definition\Bigquery;
use LogicException;

/**
 * Partition values of every imported row, rendered by SqlBuilder as a destination-only predicate
 * so BigQuery prunes the destination partitions the PK join has to read.
 */
final class PartitionAwareImportFilter
{
    // distinct value of a non-NULL integer-range value outside the range, which BigQuery stores in __UNPARTITIONED__
    public const UNPARTITIONED = '__UNPARTITIONED__';

    // values are produced by SqlBuilder::getSelectDistinctPartitionValuesCommand() in these formats
    private const VALUE_PATTERNS = [
        PartitionAwareImportColumn::GRANULARITY_HOUR => '/^\d{4}-\d{2}-\d{2} \d{2}$/',
        PartitionAwareImportColumn::GRANULARITY_DAY => '/^\d{4}-\d{2}-\d{2}$/',
        PartitionAwareImportColumn::GRANULARITY_MONTH => '/^\d{4}-\d{2}$/',
        PartitionAwareImportColumn::GRANULARITY_YEAR => '/^\d{4}$/',
    ];
    private const DATE_PATTERN = '/^\d{4}-\d{2}-\d{2}$/';
    private const INT64_PATTERN = '/^-?\d{1,19}$/';

    /**
     * @param list<string> $values partition values; for integer range the bucket starts
     * @param bool $coversUnpartitioned integer range only: the source has values outside the range
     */
    private function __construct(
        public readonly PartitionAwareImportColumn $column,
        public readonly array $values,
        public readonly bool $coversUnpartitioned = false,
    ) {
    }

    /**
     * Number of destination partitions the filter keeps.
     */
    public function partitionCount(): int
    {
        return count($this->values) + ($this->coversUnpartitioned ? 1 : 0);
    }

    /**
     * $values must be the distinct partition values of the WHOLE source table: a value missing here
     * would make MERGE insert a duplicate instead of updating the existing row.
     * Null (no pruning) when there is nothing to filter on or more values than $maxValues.
     *
     * @param string[] $values
     */
    public static function fromDistinctValues(
        PartitionAwareImportColumn $column,
        array $values,
        int $maxValues,
    ): ?self {
        $values = array_values(array_unique($values));
        if ($values === [] || count($values) > $maxValues) {
            return null;
        }

        if ($column->range !== null) {
            return self::fromBucketStarts($column, $column->range, $values);
        }

        $pattern = match ($column->type) {
            Bigquery::TYPE_DATE => self::DATE_PATTERN,
            default => self::VALUE_PATTERNS[$column->granularity ?? ''] ?? null,
        };
        if ($pattern === null) {
            throw new LogicException(sprintf('Unsupported partition granularity "%s".', $column->granularity));
        }
        foreach ($values as $value) {
            if (preg_match($pattern, $value) !== 1) {
                throw new LogicException(sprintf(
                    'Unexpected partition value "%s" for column "%s".',
                    $value,
                    $column->columnName,
                ));
            }
        }

        sort($values, SORT_STRING);

        return new self($column, $values);
    }

    /**
     * @param non-empty-list<string> $values
     */
    private static function fromBucketStarts(
        PartitionAwareImportColumn $column,
        PartitionRangeColumn $range,
        array $values,
    ): self {
        [$rangeStart, $rangeEnd, $interval] = [$range->rangeStart, $range->rangeEnd, $range->rangeInterval];
        if ($rangeStart === null || $rangeEnd === null || $interval === null) {
            throw new LogicException(sprintf('Column "%s" has no integer range.', $column->columnName));
        }
        $coversUnpartitioned = false;
        $starts = [];
        foreach ($values as $value) {
            if ($value === self::UNPARTITIONED) {
                $coversUnpartitioned = true;
                continue;
            }
            if (preg_match(self::INT64_PATTERN, $value) !== 1
                // (int) clamps out-of-range digits to PHP_INT_MIN/MAX; the round trip also rejects "-0" and "007"
                || (string) (int) $value !== $value
                || (int) $value < $rangeStart
                || (int) $value >= $rangeEnd
                // remainders instead of $value - $rangeStart, which can overflow INT64
                || ((int) $value % $interval - $rangeStart % $interval) % $interval !== 0
            ) {
                throw new LogicException(sprintf(
                    'Unexpected partition value "%s" for column "%s".',
                    $value,
                    $column->columnName,
                ));
            }
            $starts[] = $value;
        }
        // SORT_NUMERIC compares as float and misorders values above 2^53
        usort($starts, static fn(string $a, string $b): int => (int) $a <=> (int) $b);

        return new self($column, $starts, $coversUnpartitioned);
    }
}
