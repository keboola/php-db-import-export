<?php

declare(strict_types=1);

namespace Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable;

use DateTimeImmutable;
use DateTimeZone;
use Keboola\Datatype\Definition\BaseType;
use Keboola\Datatype\Definition\Bigquery;
use Keboola\Db\Import\Exception;
use Keboola\Db\ImportExport\Backend\Bigquery\BigqueryImportOptions;
use Keboola\Db\ImportExport\Backend\Helper\BackendHelper;
use Keboola\Db\ImportExport\Backend\TimestampMode;
use Keboola\Db\ImportExport\Backend\ToStageImporterInterface;
use Keboola\TableBackendUtils\Column\Bigquery\BigqueryColumn;
use Keboola\TableBackendUtils\Escaping\Bigquery\BigqueryQuote;
use Keboola\TableBackendUtils\Table\Bigquery\BigqueryTableDefinition;
use Keboola\TableBackendUtils\Table\Bigquery\BigqueryTableQueryBuilder;
use LogicException;

class SqlBuilder
{
    private const SRC_ALIAS = 'src';

    // BigQuery CLUSTER BY only supports these column types; GEOGRAPHY/TIME/JSON/etc are intentionally excluded
    private const CLUSTERABLE_TYPES = [
        Bigquery::TYPE_STRING,
        Bigquery::TYPE_INT64,
        Bigquery::TYPE_INT,
        Bigquery::TYPE_SMALLINT,
        Bigquery::TYPE_INTEGER,
        Bigquery::TYPE_BIGINT,
        Bigquery::TYPE_TINYINT,
        Bigquery::TYPE_BYTEINT,
        Bigquery::TYPE_NUMERIC,
        Bigquery::TYPE_DECIMAL,
        Bigquery::TYPE_BIGNUMERIC,
        Bigquery::TYPE_BIGDECIMAL,
        Bigquery::TYPE_DATE,
        Bigquery::TYPE_DATETIME,
        Bigquery::TYPE_TIMESTAMP,
        Bigquery::TYPE_BOOL,
        Bigquery::TYPE_BOOLEAN,
    ];

    private const MAX_CLUSTER_BY_COLUMNS = 4;

    public const PARTITION_VALUE_ALIAS = 'partition_value';
    public const RANGE_START_ALIAS = 'range_start';
    public const PARTITION_COUNT_ALIAS = 'partition_count';
    public const HAS_NULL_UNIT_ALIAS = 'has_null_unit';

    // BigQuery format element => PHP format parsing it back; %E4Y keeps years zero-padded to 4 digits
    private const PARTITION_UNIT_FORMATS = [
        PartitionAwareImportColumn::GRANULARITY_HOUR => ['%E4Y-%m-%d %H', '!Y-m-d H', '+1 hour'],
        PartitionAwareImportColumn::GRANULARITY_DAY => ['%E4Y-%m-%d', '!Y-m-d', '+1 day'],
        PartitionAwareImportColumn::GRANULARITY_MONTH => ['%E4Y-%m', '!Y-m', '+1 month'],
        PartitionAwareImportColumn::GRANULARITY_YEAR => ['%E4Y', '!Y', '+1 year'],
    ];

    private function assertColumnExist(
        BigqueryTableDefinition $tableDefinition,
        BigqueryColumn $columnDefinition,
    ): BigqueryColumn {
        $destinationColumn = null;
        // case sensitive search
        /** @var BigqueryColumn $col */
        foreach ($tableDefinition->getColumnsDefinitions() as $col) {
            if ($col->getColumnName() === $columnDefinition->getColumnName()) {
                $destinationColumn = $col;
                break;
            }
        }
        if ($destinationColumn === null) {
            throw new Exception(
                sprintf(
                    'Columns "%s" can be imported as it was not found between columns "%s" of destination table.',
                    $columnDefinition->getColumnName(),
                    implode(', ', $tableDefinition->getColumnsNames()),
                ),
                Exception::UNKNOWN_ERROR,
            );
        }

        return $destinationColumn;
    }

    public function getBeginTransaction(): string
    {
        return 'BEGIN TRANSACTION';
    }

    public function getCommitTransaction(): string
    {
        return 'COMMIT TRANSACTION';
    }

    public function getRollbackTransaction(): string
    {
        return 'ROLLBACK TRANSACTION;';
    }

    /**
     * SQL to drop table. DOES NOT check existence of table
     */
    public function getDropTableUnsafe(string $dbName, string $tableName): string
    {
        return sprintf(
            'DROP TABLE %s.%s',
            BigqueryQuote::quoteSingleIdentifier($dbName),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );
    }

    public function getDropTableIfExistsCommand(
        string $schema,
        string $tableName,
    ): string {
        return sprintf(
            'DROP TABLE IF EXISTS %s.%s',
            BigqueryQuote::quoteSingleIdentifier($schema),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );
    }

    /**
     * @return string[]
     */
    private function getColumnSetSqlPartForStringTable(
        BigqueryTableDefinition $sourceTableDefinition,
        BigqueryTableDefinition $destinationTableDefinition,
        BigqueryImportOptions $importOptions,
        bool $withAliases = true,
    ): array {
        $columnsSetSql = [];
        /** @var BigqueryColumn $columnDefinition */
        foreach ($sourceTableDefinition->getColumnsDefinitions() as $columnDefinition) {
            $destinationColumn = $this->assertColumnExist($destinationTableDefinition, $columnDefinition);
            // column aliases are valid in INSERT INTO ... SELECT but a syntax error in MERGE ... VALUES
            $alias = $withAliases
                ? ' AS ' . BigqueryQuote::quoteSingleIdentifier($columnDefinition->getColumnName())
                : '';
            if (in_array($columnDefinition->getColumnName(), $importOptions->getConvertEmptyValuesToNull(), true)) {
                // use nullif only for string base type
                if ($columnDefinition->getColumnDefinition()->getBasetype() === BaseType::STRING) {
                    $nullifExpr = sprintf(
                        'NULLIF(%s.%s, \'\')',
                        BigqueryQuote::quoteSingleIdentifier(self::SRC_ALIAS),
                        BigqueryQuote::quoteSingleIdentifier($columnDefinition->getColumnName()),
                    );
                    // Cast to destination type when staging columns are STRING
                    // but destination is typed (e.g. TIMESTAMP from cross-backend CSV loads)
                    $destType = $destinationColumn->getColumnDefinition()->getType();
                    if (strtoupper($destType) !== 'STRING') {
                        $columnsSetSql[] = sprintf(
                            'CAST(%s AS %s)%s',
                            $nullifExpr,
                            $destType,
                            $alias,
                        );
                    } else {
                        $columnsSetSql[] = $nullifExpr;
                    }
                } else {
                    $columnsSetSql[] = BigqueryQuote::quoteSingleIdentifier($columnDefinition->getColumnName());
                }
            } elseif ($columnDefinition->getColumnDefinition()->getBasetype() === BaseType::STRING) {
                $columnsSetSql[] = sprintf(
                    'CAST(COALESCE(%s.%s, \'\') as %s)%s',
                    BigqueryQuote::quoteSingleIdentifier(self::SRC_ALIAS),
                    BigqueryQuote::quoteSingleIdentifier($columnDefinition->getColumnName()),
                    $destinationColumn->getColumnDefinition()->getType(),
                    $alias,
                );
            } else {
                // on columns other than string dont use COALESCE, use direct cast
                // this will fail if the column is not null, but this is expected
                $columnsSetSql[] = sprintf(
                    'CAST(%s.%s as %s)%s',
                    BigqueryQuote::quoteSingleIdentifier(self::SRC_ALIAS),
                    BigqueryQuote::quoteSingleIdentifier($columnDefinition->getColumnName()),
                    $destinationColumn->getColumnDefinition()->getType(),
                    $alias,
                );
            }
        }
        return $columnsSetSql;
    }

    public function getTableExistsCommand(string $dbName, string $tableName): string
    {
        return sprintf(
            <<< SQL
SELECT COUNT(*) AS count FROM %s.INFORMATION_SCHEMA.TABLES WHERE `table_type` != 'VIEW' AND table_name = %s;
SQL,
            BigqueryQuote::quoteSingleIdentifier($dbName),
            BigqueryQuote::quote($tableName),
        );
    }

    public function getInsertAllIntoTargetTableCommand(
        BigqueryTableDefinition $sourceTableDefinition,
        BigqueryTableDefinition $destinationTableDefinition,
        BigqueryImportOptions $importOptions,
        string $timestamp,
        ?string $sourceCondition = null,
    ): string {
        $destinationTable = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($destinationTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($destinationTableDefinition->getTableName()),
        );

        [$columnsToInsert, $columnsSetSql] = $this->getInsertColumnsAndValues(
            $sourceTableDefinition,
            $destinationTableDefinition,
            $importOptions,
            $timestamp,
        );

        return sprintf(
            'INSERT INTO %s (%s) SELECT %s FROM %s.%s AS %s%s',
            $destinationTable,
            $this->getColumnsString($columnsToInsert),
            implode(',', $columnsSetSql),
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getTableName()),
            BigqueryQuote::quoteSingleIdentifier(self::SRC_ALIAS),
            $sourceCondition === null ? '' : ' WHERE ' . $sourceCondition,
        );
    }

    private function getPartitionValueExpression(PartitionRangeColumn $column): string
    {
        return sprintf(
            'SAFE_CAST(`src`.%s AS %s)',
            BigqueryQuote::quoteSingleIdentifier($column->columnName),
            $column->type,
        );
    }

    private function getPartitionUnitExpression(PartitionRangeColumn $column): string
    {
        $value = $this->getPartitionValueExpression($column);

        return match ($column->type) {
            Bigquery::TYPE_DATE => sprintf('DATE_TRUNC(%s, %s)', $value, $column->granularity),
            Bigquery::TYPE_DATETIME => sprintf('DATETIME_TRUNC(%s, %s)', $value, $column->granularity),
            Bigquery::TYPE_TIMESTAMP => sprintf("TIMESTAMP_TRUNC(%s, %s, 'UTC')", $value, $column->granularity),
            Bigquery::TYPE_INT64 => sprintf(
                'IF(%s >= %d AND %s < %d, %d + DIV(%s - %d, %d) * %d, NULL)',
                $value,
                $column->rangeStart,
                $value,
                $column->rangeEnd,
                $column->rangeStart,
                $value,
                $column->rangeStart,
                $column->rangeInterval,
                $column->rangeInterval,
            ),
        };
    }

    public function getSelectPartitionRangeStartsCommand(
        BigqueryTableDefinition $sourceTableDefinition,
        PartitionRangeColumn $column,
        int $maxPartitionsPerRange,
    ): string {
        return sprintf(
            'SELECT CAST(`unit` AS STRING) AS `%s`, `%s` FROM '
            . '(SELECT `unit`, ROW_NUMBER() OVER (ORDER BY `unit`) AS `unit_number`, COUNT(*) OVER () AS `%s` FROM '
            . '(SELECT DISTINCT %s AS `unit` FROM %s.%s AS `src`) WHERE `unit` IS NOT NULL) '
            . 'WHERE MOD(`unit_number` - 1, %d) = 0 ORDER BY `unit_number`',
            self::RANGE_START_ALIAS,
            self::PARTITION_COUNT_ALIAS,
            self::PARTITION_COUNT_ALIAS,
            $this->getPartitionUnitExpression($column),
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getTableName()),
            $maxPartitionsPerRange,
        );
    }

    public function getSelectHasNullPartitionUnitCommand(
        BigqueryTableDefinition $sourceTableDefinition,
        PartitionRangeColumn $column,
    ): string {
        return sprintf(
            'SELECT EXISTS(SELECT 1 FROM %s.%s AS `src` WHERE %s IS NULL) AS `%s`',
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getTableName()),
            $this->getPartitionUnitExpression($column),
            self::HAS_NULL_UNIT_ALIAS,
        );
    }

    /**
     * @return non-empty-list<string>
     */
    public function getPartitionRangeSourceConditions(PartitionRanges $ranges): array
    {
        $unit = $this->getPartitionUnitExpression($ranges->column);
        $literal = static fn(string $value): string => sprintf(
            'CAST(%s AS %s)',
            BigqueryQuote::quote($value),
            $ranges->column->type,
        );
        $conditions = [];
        foreach ($ranges->rangeStarts as $index => $start) {
            if (isset($ranges->rangeStarts[$index + 1])) {
                $conditions[] = sprintf(
                    '(%s >= %s AND %s < %s)',
                    $unit,
                    $literal($start),
                    $unit,
                    $literal($ranges->rangeStarts[$index + 1]),
                );
            } else {
                $conditions[] = sprintf('%s >= %s', $unit, $literal($start));
            }
        }
        if ($ranges->hasNullUnit) {
            $conditions[] = sprintf('%s IS NULL', $unit);
        }
        return $conditions;
    }

    /**
     * Column list + value expressions for inserting sourceTableDefinition rows into destinationTableDefinition,
     * shared by getInsertAllIntoTargetTableCommand() and the MERGE...WHEN NOT MATCHED branch in getMergeCommand().
     *
     * @return array{0: string[], 1: string[]}
     */
    private function getInsertColumnsAndValues(
        BigqueryTableDefinition $sourceTableDefinition,
        BigqueryTableDefinition $destinationTableDefinition,
        BigqueryImportOptions $importOptions,
        string $timestamp,
        bool $withAliases = true,
    ): array {
        $columnsToInsert = $sourceTableDefinition->getColumnsNames();
        $useTimestamp = !in_array(ToStageImporterInterface::TIMESTAMP_COLUMN_NAME, $columnsToInsert, true)
            && $importOptions->useTimestamp();

        if ($useTimestamp) {
            $columnsToInsert = array_merge(
                $sourceTableDefinition->getColumnsNames(),
                [ToStageImporterInterface::TIMESTAMP_COLUMN_NAME],
            );
        }

        if ($importOptions->usingUserDefinedTypes()) {
            $columnsSetSql = [];
            /** @var BigqueryColumn $columnDefinition */
            foreach ($sourceTableDefinition->getColumnsDefinitions() as $columnDefinition) {
                $this->assertColumnExist($destinationTableDefinition, $columnDefinition);
                $columnsSetSql[] = sprintf(
                    '%s.%s',
                    BigqueryQuote::quoteSingleIdentifier(self::SRC_ALIAS),
                    BigqueryQuote::quoteSingleIdentifier($columnDefinition->getColumnName()),
                );
            }
        } else {
            $columnsSetSql = $this->getColumnSetSqlPartForStringTable(
                $sourceTableDefinition,
                $destinationTableDefinition,
                $importOptions,
                $withAliases,
            );
        }

        if ($useTimestamp) {
            $columnsSetSql[] = sprintf(
                'CAST(%s as %s)',
                BigqueryQuote::quote($timestamp),
                Bigquery::TYPE_TIMESTAMP,
            );
        }

        return [$columnsToInsert, $columnsSetSql];
    }

    public function getTruncateTable(string $schema, string $tableName): string
    {
        return sprintf(
            'TRUNCATE TABLE %s.%s',
            BigqueryQuote::quoteSingleIdentifier($schema),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );
    }

    /**
     * @param string[] $columns
     */
    public function getColumnsString(
        array $columns,
        string $delimiter = ', ',
        ?string $tableAlias = null,
    ): string {
        return implode(
            $delimiter,
            array_map(
                static function ($columns) use (
                    $tableAlias,
                ) {
                    $alias = $tableAlias === null ? '' : $tableAlias . '.';
                    return $alias . BigqueryQuote::quoteSingleIdentifier($columns);
                },
                $columns,
            ),
        );
    }

    /**
     * Aggregation-based dedup: GROUP BY + ANY_VALUE(row) avoids the redundant ORDER BY sort of
     * ROW_NUMBER() OVER (PARTITION BY pk ORDER BY pk), and CLUSTER BY prunes shuffle on the PK join
     * done later in getMergeCommand(). Row selection among PK duplicates is arbitrary.
     *
     * @param string[] $primaryKeys
     */
    public function getCreateDedupTable(
        BigqueryTableDefinition $stagingTableDefinition,
        string $dedupTableName,
        array $primaryKeys,
    ): string {
        $clusterByClause = $this->getClusterByClause($stagingTableDefinition, $primaryKeys);

        $stage = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($stagingTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($stagingTableDefinition->getTableName()),
        );

        $columnNames = $stagingTableDefinition->getColumnsNames();
        // bare range-variable references (ANY_VALUE(src), a.col) must not collide with column names
        $srcAlias = self::SRC_ALIAS;
        while (in_array($srcAlias, $columnNames, true)) {
            $srcAlias .= '_';
        }
        $rowAlias = 'a';
        while (in_array($rowAlias, $columnNames, true) || $rowAlias === $srcAlias) {
            $rowAlias .= '_';
        }

        $groupBySql = $this->getColumnsString($primaryKeys, ', ', $srcAlias);

        // struct field access on ANY_VALUE(src) keeps whole-row dedup semantics while producing
        // named output columns; CLUSTER BY cannot resolve columns of a value table (SELECT AS VALUE)
        $columnsSql = implode(', ', array_map(
            static fn(string $columnName) => sprintf(
                '%s.%s',
                BigqueryQuote::quoteSingleIdentifier($rowAlias),
                BigqueryQuote::quoteSingleIdentifier($columnName),
            ),
            $columnNames,
        ));

        return sprintf(
            <<< SQL
CREATE OR REPLACE TABLE %s.%s
%s%s
AS
SELECT %s FROM (
    SELECT ANY_VALUE(%s) AS %s FROM %s AS %s GROUP BY %s
)
SQL,
            BigqueryQuote::quoteSingleIdentifier($stagingTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($dedupTableName),
            $clusterByClause,
            BigqueryTableQueryBuilder::getExpirationOptionsSql(BackendHelper::TEMP_TABLE_EXPIRATION_HOURS),
            $columnsSql,
            BigqueryQuote::quoteSingleIdentifier($srcAlias),
            BigqueryQuote::quoteSingleIdentifier($rowAlias),
            $stage,
            BigqueryQuote::quoteSingleIdentifier($srcAlias),
            $groupBySql,
        );
    }

    /**
     * @param string[] $primaryKeys
     */
    private function getClusterByClause(
        BigqueryTableDefinition $stagingTableDefinition,
        array $primaryKeys,
    ): string {
        $clusterableColumns = [];
        foreach ($primaryKeys as $primaryKey) {
            $type = null;
            /** @var BigqueryColumn $columnDefinition */
            foreach ($stagingTableDefinition->getColumnsDefinitions() as $columnDefinition) {
                if ($columnDefinition->getColumnName() === $primaryKey) {
                    $type = $columnDefinition->getColumnDefinition()->getType();
                    break;
                }
            }
            if ($type === null || !in_array(strtoupper($type), self::CLUSTERABLE_TYPES, true)) {
                // any non-clusterable PK column type disqualifies clustering entirely
                return '';
            }
            $clusterableColumns[] = $primaryKey;
        }

        $clusterableColumns = array_slice($clusterableColumns, 0, self::MAX_CLUSTER_BY_COLUMNS);

        return sprintf(
            'CLUSTER BY %s ',
            $this->getColumnsString($clusterableColumns),
        );
    }

    /**
     * Single atomic upsert for the PK dedup path, so no explicit BEGIN/COMMIT is required around it.
     */
    public function getMergeCommand(
        BigqueryTableDefinition $stagingTableDefinition,
        BigqueryTableDefinition $destinationTableDefinition,
        BigqueryImportOptions $importOptions,
        string $timestampValue,
        ?PartitionAwareImportFilter $partitionAwareImportFilter = null,
        ?string $sourceCondition = null,
    ): string {
        $columnsSet = $this->getColumnsSetForUpdate(
            $stagingTableDefinition,
            $destinationTableDefinition,
            $importOptions,
            $timestampValue,
        );
        $columnsComparisonSql = $this->getColumnsComparisonSql(
            $stagingTableDefinition,
            $destinationTableDefinition,
            $importOptions,
        );
        // no column aliases: MERGE ... VALUES rejects `expr AS col` (INSERT ... SELECT allows it)
        [$insertColumns, $insertValues] = $this->getInsertColumnsAndValues(
            $stagingTableDefinition,
            $destinationTableDefinition,
            $importOptions,
            $timestampValue,
            false,
        );

        $dest = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($destinationTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($destinationTableDefinition->getTableName()),
        );
        $src = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($stagingTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($stagingTableDefinition->getTableName()),
        );
        if ($sourceCondition !== null) {
            $src = sprintf('(SELECT * FROM %s AS `src` WHERE %s)', $src, $sourceCondition);
        }

        return sprintf(
            'MERGE %s AS `dest` USING %s AS `src` ON %s%s'
            . ' WHEN MATCHED AND (%s) THEN UPDATE SET %s'
            . ' WHEN NOT MATCHED THEN INSERT (%s) VALUES (%s)',
            $dest,
            $src,
            $this->getPrimaryKeyWhereConditions(
                $destinationTableDefinition->getPrimaryKeysNames(),
                $importOptions,
                $destinationTableDefinition,
            ),
            $this->getPartitionAwareImportConjunct($partitionAwareImportFilter),
            implode(' OR ', $columnsComparisonSql),
            implode(', ', $columnsSet),
            $this->getColumnsString($insertColumns),
            implode(',', $insertValues),
        );
    }

    /**
     * @return string[]
     */
    private function getColumnsSetForUpdate(
        BigqueryTableDefinition $stagingTableDefinition,
        BigqueryTableDefinition $destinationTableDefinition,
        BigqueryImportOptions $importOptions,
        string $timestampValue,
    ): array {
        $columnsSet = [];

        foreach ($stagingTableDefinition->getColumnsNames() as $columnName) {
            if ($importOptions->usingUserDefinedTypes()
                || ($importOptions->timestampMode === TimestampMode::FromSource
                    && $columnName === ToStageImporterInterface::TIMESTAMP_COLUMN_NAME)
            ) {
                // if table is typed
                // if timestamp from source and column is _timestamp column
                // do not convert nulls or empty strings
                $columnsSet[] = sprintf(
                    '%s = `src`.%s',
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                );
                continue;
            }

            // Resolve destination column type for CAST (needed when staging is STRING
            // but destination is typed, e.g. cross-backend CSV loads)
            $destType = null;
            /** @var BigqueryColumn $col */
            foreach ($destinationTableDefinition->getColumnsDefinitions() as $col) {
                if ($col->getColumnName() === $columnName) {
                    $destType = $col->getColumnDefinition()->getType();
                    break;
                }
            }

            // if string table convert nulls<=>''
            if (in_array($columnName, $importOptions->getConvertEmptyValuesToNull(), true)) {
                $expr = sprintf(
                    'IF(`src`.%s = \'\', NULL, `src`.%s)',
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                );
            } else {
                $expr = sprintf(
                    'COALESCE(`src`.%s, \'\')',
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                );
            }

            // Cast to destination type when staging columns are STRING
            if ($destType !== null && strtoupper($destType) !== 'STRING') {
                $columnsSet[] = sprintf(
                    '%s = CAST(%s AS %s)',
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                    $expr,
                    $destType,
                );
            } else {
                $columnsSet[] = sprintf(
                    '%s = %s',
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                    $expr,
                );
            }
        }

        if ($importOptions->useTimestamp()) {
            $columnsSet[] = sprintf(
                '%s = \'%s\'',
                BigqueryQuote::quoteSingleIdentifier(ToStageImporterInterface::TIMESTAMP_COLUMN_NAME),
                $timestampValue,
            );
        }

        return $columnsSet;
    }

    /**
     * @return string[]
     */
    private function getColumnsComparisonSql(
        BigqueryTableDefinition $stagingTableDefinition,
        BigqueryTableDefinition $destinationTableDefinition,
        BigqueryImportOptions $importOptions,
    ): array {
        if ($importOptions->usingUserDefinedTypes()) {
            return array_map(
                static function ($columnName) {
                    return sprintf(
                        '`dest`.%s IS DISTINCT FROM `src`.%s',
                        BigqueryQuote::quoteSingleIdentifier($columnName),
                        BigqueryQuote::quoteSingleIdentifier($columnName),
                    );
                },
                $stagingTableDefinition->getColumnsNames(),
            );
        }

        $columnsComparisonSql = [];
        foreach ($stagingTableDefinition->getColumnsNames() as $key => $columnName) {
            if ($importOptions->timestampMode === TimestampMode::FromSource
                && $columnName === ToStageImporterInterface::TIMESTAMP_COLUMN_NAME
            ) {
                // do not compare timestamp column if it is taken from source
                continue;
            }
            // Resolve destination column type for comparison
            $destColType = null;
            /** @var BigqueryColumn $col */
            foreach ($destinationTableDefinition->getColumnsDefinitions() as $col) {
                if ($col->getColumnName() === $columnName) {
                    $destColType = $col->getColumnDefinition()->getType();
                    break;
                }
            }

            if ($destColType !== null && strtoupper($destColType) !== 'STRING') {
                // Cast dest to STRING so comparison works when staging columns are STRING
                // but destination columns are typed (e.g. INT64 from cross-backend CSV loads).
                // Not IS DISTINCT FROM: NULL vs '' would then update and fail on CAST('' AS INT64).
                $columnsComparisonSql[$key] = sprintf(
                    'COALESCE(CAST(`dest`.%s AS STRING), \'\') != COALESCE(`src`.%s, \'\')',
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                );
            } else {
                // a column added to an existing table holds NULL on old rows (BigQuery cannot add
                // a REQUIRED or DEFAULT column) and NULL != x is never true
                $columnsComparisonSql[$key] = sprintf(
                    'COALESCE(`dest`.%s, \'\') != COALESCE(`src`.%s, \'\')',
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                    BigqueryQuote::quoteSingleIdentifier($columnName),
                );
            }
        }

        return $columnsComparisonSql;
    }

    /**
     * @param string[] $primaryKeys
     */
    private function getPrimaryKeyWhereConditions(
        array $primaryKeys,
        BigqueryImportOptions $importOptions,
        BigqueryTableDefinition $destinationTableDefinition,
    ): string {
        $pkWhereSql = array_map(
            function (string $col) use ($importOptions, $destinationTableDefinition) {
                if ($importOptions->usingUserDefinedTypes()) {
                    return sprintf(
                        '`dest`.%s = `src`.%s',
                        BigqueryQuote::quoteSingleIdentifier($col),
                        BigqueryQuote::quoteSingleIdentifier($col),
                    );
                }

                // Check if PK column needs CAST
                $destColType = null;
                $destColNullable = false;
                /**
            * @var BigqueryColumn $colDef
            */
                foreach ($destinationTableDefinition->getColumnsDefinitions() as $colDef) {
                    if ($colDef->getColumnName() === $col) {
                        $destColType = $colDef->getColumnDefinition()->getType();
                        $destColNullable = $colDef->getColumnDefinition()->isNullable();
                        break;
                    }
                }

                $destSql = sprintf('`dest`.%s', BigqueryQuote::quoteSingleIdentifier($col));
                if ($destColType !== null && strtoupper($destColType) !== 'STRING') {
                    // Cast dest to STRING so comparison works when staging columns are STRING
                    // but destination columns are typed (e.g. INT64 from cross-backend CSV loads)
                    $destSql = sprintf('CAST(%s AS STRING)', $destSql);
                }
                if ($destColNullable) {
                    // a nullable key can hold NULL (e.g. a workspace key with convertEmptyValuesToNull) and
                    // NULL = x is never true; a REQUIRED key keeps the plain join
                    $destSql = sprintf('COALESCE(%s, \'\')', $destSql);
                }

                return sprintf(
                    '%s = COALESCE(`src`.%s, \'\')',
                    $destSql,
                    BigqueryQuote::quoteSingleIdentifier($col),
                );
            },
            $primaryKeys,
        );

        return implode(' AND ', $pkWhereSql) . ' ';
    }

    /**
     * Distinct partition units of the whole source table, formatted as PartitionAwareImportFilter expects.
     * SAFE_CAST: string-table sources hold the canonical text of the typed destination value; text that
     * fails to cast cannot equal CAST(dest AS STRING) in the PK join, so dropping it loses no match.
     * A nullable primary key also matches NULL against '' in the PK join; the pruning predicate on the bare
     * partition column excludes NULL partitions, so partition-aware import assumes a REQUIRED partition column.
     */
    public function getSelectDistinctPartitionValuesCommand(
        BigqueryTableDefinition $sourceTableDefinition,
        PartitionAwareImportColumn $column,
        int $limit,
    ): string {
        if ($column->range !== null) {
            return $this->getSelectDistinctBucketStartsCommand($sourceTableDefinition, $column->range, $limit);
        }
        $value = sprintf(
            'SAFE_CAST(%s AS %s)',
            BigqueryQuote::quoteSingleIdentifier($column->columnName),
            $column->type,
        );
        $valueSql = match ($column->type) {
            Bigquery::TYPE_INT64 => sprintf('CAST(%s AS STRING)', $value),
            Bigquery::TYPE_DATE => sprintf(
                'FORMAT_DATE(%s, %s)',
                BigqueryQuote::quote(self::PARTITION_UNIT_FORMATS[PartitionAwareImportColumn::GRANULARITY_DAY][0]),
                $value,
            ),
            Bigquery::TYPE_DATETIME => sprintf(
                'FORMAT_DATETIME(%s, %s)',
                BigqueryQuote::quote($this->getPartitionUnitFormat($column)[0]),
                $value,
            ),
            // partition boundaries of TIMESTAMP columns are in UTC
            default => sprintf(
                'FORMAT_TIMESTAMP(%s, %s, \'UTC\')',
                BigqueryQuote::quote($this->getPartitionUnitFormat($column)[0]),
                $value,
            ),
        };

        return sprintf(
            'SELECT DISTINCT %3$s FROM (SELECT %1$s AS %3$s FROM %2$s) WHERE %3$s IS NOT NULL LIMIT %4$d',
            $valueSql,
            sprintf(
                '%s.%s',
                BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getSchemaName()),
                BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getTableName()),
            ),
            BigqueryQuote::quoteSingleIdentifier(self::PARTITION_VALUE_ALIAS),
            $limit,
        );
    }

    /**
     * Integer range: one value per destination partition the source rows fall into, so the threshold counts
     * partitions, not IDs. A non-NULL value outside the range lands in BigQuery's __UNPARTITIONED__ partition.
     */
    private function getSelectDistinctBucketStartsCommand(
        BigqueryTableDefinition $sourceTableDefinition,
        PartitionRangeColumn $column,
        int $limit,
    ): string {
        return sprintf(
            'SELECT DISTINCT %1$s FROM (SELECT IF(%2$s IS NULL, NULL, IFNULL(CAST(%3$s AS STRING), %4$s)) AS %1$s'
            . ' FROM %5$s.%6$s AS `src`) WHERE %1$s IS NOT NULL LIMIT %7$d',
            BigqueryQuote::quoteSingleIdentifier(self::PARTITION_VALUE_ALIAS),
            $this->getPartitionValueExpression($column),
            $this->getPartitionUnitExpression($column),
            BigqueryQuote::quote(PartitionAwareImportFilter::UNPARTITIONED),
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($sourceTableDefinition->getTableName()),
            $limit,
        );
    }

    private function getPartitionAwareImportConjunct(?PartitionAwareImportFilter $filter): string
    {
        if ($filter === null) {
            return '';
        }
        // the PK conditions end with a space
        return 'AND ' . $this->getPartitionAwareImportCondition($filter) . ' ';
    }

    /**
     * Predicate on the bare destination column with typed literals: BigQuery prunes only on
     * plan-time constants compared to the partitioning column itself (not CAST(dest.col AS STRING)).
     */
    private function getPartitionAwareImportCondition(PartitionAwareImportFilter $filter): string
    {
        $column = $filter->column;
        $dest = sprintf(
            '`dest`.%s',
            BigqueryQuote::quoteSingleIdentifier($column->columnName),
        );

        if ($column->range !== null) {
            return $this->getBucketRangesCondition($dest, $column->range, $filter);
        }
        if ($column->type === Bigquery::TYPE_DATE) {
            return sprintf('%s IN (%s)', $dest, implode(', ', array_map(
                static fn(string $value) => 'DATE ' . BigqueryQuote::quote($value),
                $filter->values,
            )));
        }

        // TIMESTAMP and DATETIME: one half-open range per partition unit
        [, $phpFormat, $unitStep] = $this->getPartitionUnitFormat($column);
        $literal = static fn(DateTimeImmutable $value): string => $column->type === Bigquery::TYPE_TIMESTAMP
            ? 'TIMESTAMP ' . BigqueryQuote::quote($value->format('Y-m-d H:i:s') . '+00')
            : 'DATETIME ' . BigqueryQuote::quote($value->format('Y-m-d H:i:s'));
        $ranges = [];
        foreach ($filter->values as $value) {
            $start = DateTimeImmutable::createFromFormat($phpFormat, $value, new DateTimeZone('UTC'));
            if ($start === false) {
                throw new LogicException(sprintf('Cannot parse partition value "%s".', $value));
            }
            $end = $start->modify($unitStep);
            if ((int) $end->format('Y') > 9999) {
                // the last representable unit has no upper bound literal
                $ranges[] = sprintf('%s >= %s', $dest, $literal($start));
                continue;
            }
            $ranges[] = sprintf('(%1$s >= %2$s AND %1$s < %3$s)', $dest, $literal($start), $literal($end));
        }

        return '(' . implode(' OR ', $ranges) . ')';
    }

    /**
     * Half-open ranges of adjacent buckets merged, so the length grows with the gaps, not the buckets.
     */
    private function getBucketRangesCondition(
        string $dest,
        PartitionRangeColumn $range,
        PartitionAwareImportFilter $filter,
    ): string {
        [$rangeStart, $rangeEnd, $interval] = [$range->rangeStart, $range->rangeEnd, $range->rangeInterval];
        if ($rangeStart === null || $rangeEnd === null || $interval === null) {
            throw new LogicException(sprintf('Column "%s" has no integer range.', $range->columnName));
        }
        /** @var list<array{int, int}> $merged */
        $merged = [];
        foreach ($filter->values as $value) {
            $start = (int) $value;
            // the last bucket ends at the range end; the first check avoids INT64 overflow
            $end = $start > PHP_INT_MAX - $interval || $start + $interval > $rangeEnd
                ? $rangeEnd
                : $start + $interval;
            $last = array_key_last($merged);
            if ($last !== null && $merged[$last][1] === $start) {
                $merged[$last][1] = $end;
                continue;
            }
            $merged[] = [$start, $end];
        }
        $conditions = array_map(
            static fn(array $bounds) => sprintf('(%1$s >= %2$d AND %1$s < %3$d)', $dest, $bounds[0], $bounds[1]),
            $merged,
        );
        if ($filter->coversUnpartitioned) {
            $conditions[] = sprintf('%s < %d', $dest, $rangeStart);
            $conditions[] = sprintf('%s >= %d', $dest, $rangeEnd);
        }

        return '(' . implode(' OR ', $conditions) . ')';
    }

    /**
     * @return array{0: string, 1: string, 2: string}
     */
    private function getPartitionUnitFormat(PartitionAwareImportColumn $column): array
    {
        $format = self::PARTITION_UNIT_FORMATS[$column->granularity ?? ''] ?? null;
        if ($format === null) {
            throw new LogicException(sprintf('Unsupported partition granularity "%s".', $column->granularity));
        }
        return $format;
    }

    /**
     * @param string[] $primaryKeysNames
     */
    public function getDedupCommand(
        BigqueryTableDefinition $stagingTableDefinition,
        BigqueryTableDefinition $deduplicationTableDefinition,
        array $primaryKeysNames,
    ): string {
        if (empty($primaryKeysNames)) {
            return '';
        }

        $depudeSql = $this->getDedupSelect(
            $stagingTableDefinition,
            $deduplicationTableDefinition->getColumnsNames(),
            $primaryKeysNames,
        );

        $deduplication = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($deduplicationTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($deduplicationTableDefinition->getTableName()),
        );

        return sprintf(
            'INSERT INTO %s (%s) %s',
            $deduplication,
            $this->getColumnsString($deduplicationTableDefinition->getColumnsNames()),
            $depudeSql,
        );
    }

    /**
     * @param string[] $columns
     * @param string[] $primaryKeysNames
     */
    private function getDedupSelect(
        BigqueryTableDefinition $stagingTableDefinition,
        array $columns,
        array $primaryKeysNames,
    ): string {
        $pkSql = $this->getColumnsString(
            $primaryKeysNames,
            ',',
            self::SRC_ALIAS,
        );

        $stage = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($stagingTableDefinition->getSchemaName()),
            BigqueryQuote::quoteSingleIdentifier($stagingTableDefinition->getTableName()),
        );

        return sprintf(
            <<<SQL
SELECT %s FROM (
    SELECT %s, ROW_NUMBER() OVER (PARTITION BY %s ORDER BY %s) AS `_row_number_`
    FROM %s as %s
) AS a
    WHERE a.`_row_number_` = 1
SQL,
            $this->getColumnsString($columns, ',', 'a'),
            $this->getColumnsString($columns, ', ', self::SRC_ALIAS),
            $pkSql,
            $pkSql,
            $stage,
            self::SRC_ALIAS,
        );
    }
}
