<?php

declare(strict_types=1);

namespace Tests\Keboola\Db\ImportExportUnit\Backend\Bigquery\ToFinalTable;

use Generator;
use Keboola\Datatype\Definition\Bigquery;
use Keboola\Db\ImportExport\Backend\Bigquery\BigqueryImportOptions;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionAwareImportColumn;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionAwareImportFilter;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionRangeColumn;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionRanges;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\SqlBuilder;
use Keboola\Db\ImportExport\Backend\TimestampMode;
use Keboola\TableBackendUtils\Column\Bigquery\BigqueryColumn;
use Keboola\TableBackendUtils\Column\ColumnCollection;
use Keboola\TableBackendUtils\Table\Bigquery\BigqueryTableDefinition;
use Keboola\TableBackendUtils\Table\Bigquery\PartitioningConfig;
use Keboola\TableBackendUtils\Table\Bigquery\RangePartitioningConfig;
use Keboola\TableBackendUtils\Table\Bigquery\TimePartitioningConfig;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Exact SQL of the aggregation-based dedup / CLUSTER BY / MERGE import path.
 */
class SqlBuilderTest extends TestCase
{
    private function getInstance(): SqlBuilder
    {
        return new SqlBuilder();
    }

    /**
     * @param array{nullable?: bool, default?: string|null} $options
     */
    private function col(string $name, string $type, array $options = []): BigqueryColumn
    {
        return new BigqueryColumn($name, new Bigquery($type, $options));
    }

    /**
     * @param BigqueryColumn[] $columns
     * @param string[] $primaryKeys
     */
    private function table(
        string $schema,
        string $tableName,
        array $columns,
        array $primaryKeys = [],
    ): BigqueryTableDefinition {
        return new BigqueryTableDefinition($schema, $tableName, false, new ColumnCollection($columns), $primaryKeys);
    }

    public function testGetCreateDedupTableOptimizedSingleClusterablePk(): void
    {
        $staging = $this->table('in.c-main', 'stage', [
            $this->col('id', Bigquery::TYPE_STRING),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);

        $sql = $this->getInstance()->getCreateDedupTable($staging, 'dedup_1', ['id']);

        self::assertSame(
            <<<SQL
            CREATE OR REPLACE TABLE `in.c-main`.`dedup_1`
            CLUSTER BY `id` OPTIONS(expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR))
            AS
            SELECT `a`.`id`, `a`.`name` FROM (
                SELECT ANY_VALUE(`src`) AS `a` FROM `in.c-main`.`stage` AS `src` GROUP BY src.`id`
            )
            SQL,
            $sql,
        );
    }

    public function testGetCreateDedupTableOptimizedSkipsClusterByForNonClusterablePkType(): void
    {
        $staging = $this->table('in.c-main', 'stage', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('geo', Bigquery::TYPE_GEOGRAPHY),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);

        $sql = $this->getInstance()->getCreateDedupTable($staging, 'dedup_2', ['id', 'geo']);

        // no CLUSTER BY clause: one PK column (geo) is not a clusterable type
        self::assertSame(
            <<<SQL
            CREATE OR REPLACE TABLE `in.c-main`.`dedup_2`
            OPTIONS(expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR))
            AS
            SELECT `a`.`id`, `a`.`geo`, `a`.`name` FROM (
                SELECT ANY_VALUE(`src`) AS `a` FROM `in.c-main`.`stage` AS `src` GROUP BY src.`id`, src.`geo`
            )
            SQL,
            $sql,
        );
    }

    public function testGetCreateDedupTableOptimizedCapsClusterByAtFourColumns(): void
    {
        $staging = $this->table('in.c-main', 'stage', [
            $this->col('pk1', Bigquery::TYPE_STRING),
            $this->col('pk2', Bigquery::TYPE_STRING),
            $this->col('pk3', Bigquery::TYPE_STRING),
            $this->col('pk4', Bigquery::TYPE_STRING),
            $this->col('pk5', Bigquery::TYPE_STRING),
            $this->col('val', Bigquery::TYPE_STRING),
        ]);

        $sql = $this->getInstance()->getCreateDedupTable(
            $staging,
            'dedup_3',
            ['pk1', 'pk2', 'pk3', 'pk4', 'pk5'],
        );

        // CLUSTER BY is capped at 4 columns, but GROUP BY still dedups on the full PK
        // phpcs:disable Generic.Files.LineLength.MaxExceeded
        self::assertSame(
            <<<SQL
            CREATE OR REPLACE TABLE `in.c-main`.`dedup_3`
            CLUSTER BY `pk1`, `pk2`, `pk3`, `pk4` OPTIONS(expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR))
            AS
            SELECT `a`.`pk1`, `a`.`pk2`, `a`.`pk3`, `a`.`pk4`, `a`.`pk5`, `a`.`val` FROM (
                SELECT ANY_VALUE(`src`) AS `a` FROM `in.c-main`.`stage` AS `src` GROUP BY src.`pk1`, src.`pk2`, src.`pk3`, src.`pk4`, src.`pk5`
            )
            SQL,
            $sql,
        );
        // phpcs:enable Generic.Files.LineLength.MaxExceeded
    }

    public function testGetCreateDedupTableOptimizedAvoidsAliasCollisionWithColumnNames(): void
    {
        // user columns named like the range-variable aliases must not shadow them
        $staging = $this->table('in.c-main', 'stage', [
            $this->col('src', Bigquery::TYPE_STRING),
            $this->col('a', Bigquery::TYPE_STRING),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);

        $sql = $this->getInstance()->getCreateDedupTable($staging, 'dedup_6', ['src']);

        self::assertSame(
            <<<SQL
            CREATE OR REPLACE TABLE `in.c-main`.`dedup_6`
            CLUSTER BY `src` OPTIONS(expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR))
            AS
            SELECT `a_`.`src`, `a_`.`a`, `a_`.`name` FROM (
                SELECT ANY_VALUE(`src_`) AS `a_` FROM `in.c-main`.`stage` AS `src_` GROUP BY src_.`src`
            )
            SQL,
            $sql,
        );
    }

    public function testGetMergeCommandTypedTable(): void
    {
        $destination = $this->table('out.c-main', 'dest', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ], ['id']);
        $dedup = $this->table('in.c-main', 'dedup_4', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);
        $options = new BigqueryImportOptions(
            isIncremental: true,
            useTimestamp: true,
            usingTypes: BigqueryImportOptions::USING_TYPES_USER,
        );

        $sql = $this->getInstance()->getMergeCommand($dedup, $destination, $options, '2024-01-01 00:00:00');

        self::assertSame(
            'MERGE `out.c-main`.`dest` AS `dest` USING `in.c-main`.`dedup_4` AS `src` ON `dest`.`id` = `src`.`id`  '
            . 'WHEN MATCHED AND (`dest`.`id` IS DISTINCT FROM `src`.`id` '
            . 'OR `dest`.`name` IS DISTINCT FROM `src`.`name`) '
            . 'THEN UPDATE SET `id` = `src`.`id`, `name` = `src`.`name`, `_timestamp` = \'2024-01-01 00:00:00\' '
            . 'WHEN NOT MATCHED THEN INSERT (`id`, `name`, `_timestamp`) '
            . 'VALUES (`src`.`id`,`src`.`name`,CAST(\'2024-01-01 00:00:00\' as TIMESTAMP))',
            $sql,
        );
    }

    public function testGetMergeCommandWithSourceCondition(): void
    {
        $destination = $this->table('out.c-main', 'dest', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ], ['id']);
        $dedup = $this->table('in.c-main', 'dedup_4', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);
        $options = new BigqueryImportOptions(
            isIncremental: true,
            useTimestamp: true,
            usingTypes: BigqueryImportOptions::USING_TYPES_USER,
        );

        self::assertSame(
            'MERGE `out.c-main`.`dest` AS `dest` USING `in.c-main`.`dedup_4` AS `src` ON `dest`.`id` = `src`.`id`  '
            . 'WHEN MATCHED AND (`dest`.`id` IS DISTINCT FROM `src`.`id` '
            . 'OR `dest`.`name` IS DISTINCT FROM `src`.`name`) '
            . 'THEN UPDATE SET `id` = `src`.`id`, `name` = `src`.`name`, `_timestamp` = \'2024-01-01 00:00:00\' '
            . 'WHEN NOT MATCHED THEN INSERT (`id`, `name`, `_timestamp`) '
            . 'VALUES (`src`.`id`,`src`.`name`,CAST(\'2024-01-01 00:00:00\' as TIMESTAMP))',
            $this->getInstance()->getMergeCommand($dedup, $destination, $options, '2024-01-01 00:00:00'),
        );
        self::assertSame(
            'MERGE `out.c-main`.`dest` AS `dest` USING (SELECT * FROM `in.c-main`.`dedup_4` AS `src` '
            . 'WHERE `src`.`name` IS NULL) AS `src` ON `dest`.`id` = `src`.`id`  '
            . 'WHEN MATCHED AND (`dest`.`id` IS DISTINCT FROM `src`.`id` '
            . 'OR `dest`.`name` IS DISTINCT FROM `src`.`name`) '
            . 'THEN UPDATE SET `id` = `src`.`id`, `name` = `src`.`name`, `_timestamp` = \'2024-01-01 00:00:00\' '
            . 'WHEN NOT MATCHED THEN INSERT (`id`, `name`, `_timestamp`) '
            . 'VALUES (`src`.`id`,`src`.`name`,CAST(\'2024-01-01 00:00:00\' as TIMESTAMP))',
            $this->getInstance()->getMergeCommand(
                $dedup,
                $destination,
                $options,
                '2024-01-01 00:00:00',
                null,
                '`src`.`name` IS NULL',
            ),
        );
    }

    public function testGetMergeCommandStringTableWithConvertEmptyValuesToNullAndCrossBackendCast(): void
    {
        $destination = $this->table('out.c-main', 'dest', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
            $this->col('price', Bigquery::TYPE_NUMERIC),
        ], ['id']);
        // staging/dedup columns are STRING (e.g. cross-backend CSV load), destination is typed
        $dedup = $this->table('in.c-main', 'dedup_5', [
            $this->col('id', Bigquery::TYPE_STRING),
            $this->col('name', Bigquery::TYPE_STRING),
            $this->col('price', Bigquery::TYPE_STRING),
        ]);
        $options = new BigqueryImportOptions(
            convertEmptyValuesToNull: ['name'],
            isIncremental: true,
            useTimestamp: true,
        );

        $sql = $this->getInstance()->getMergeCommand($dedup, $destination, $options, '2024-01-01 00:00:00');

        self::assertSame(
            'MERGE `out.c-main`.`dest` AS `dest` USING `in.c-main`.`dedup_5` AS `src` '
            . 'ON COALESCE(CAST(`dest`.`id` AS STRING), \'\') = COALESCE(`src`.`id`, \'\')  '
            . 'WHEN MATCHED AND (COALESCE(CAST(`dest`.`id` AS STRING), \'\') != COALESCE(`src`.`id`, \'\') '
            . 'OR COALESCE(`dest`.`name`, \'\') != COALESCE(`src`.`name`, \'\') '
            . 'OR COALESCE(CAST(`dest`.`price` AS STRING), \'\') != COALESCE(`src`.`price`, \'\')) '
            . 'THEN UPDATE SET `id` = CAST(COALESCE(`src`.`id`, \'\') AS INT64), '
            . '`name` = IF(`src`.`name` = \'\', NULL, `src`.`name`), '
            . '`price` = CAST(COALESCE(`src`.`price`, \'\') AS NUMERIC), '
            . '`_timestamp` = \'2024-01-01 00:00:00\' '
            . 'WHEN NOT MATCHED THEN INSERT (`id`, `name`, `price`, `_timestamp`) '
            // no `AS col` aliases here: MERGE ... VALUES rejects them (INSERT ... SELECT allows them)
            . 'VALUES (CAST(COALESCE(`src`.`id`, \'\') as INT64),'
            . 'NULLIF(`src`.`name`, \'\'),'
            . 'CAST(COALESCE(`src`.`price`, \'\') as NUMERIC),'
            . 'CAST(\'2024-01-01 00:00:00\' as TIMESTAMP))',
            $sql,
        );
    }

    /**
     * For typed tables,
     * usingUserDefinedTypes() short-circuits getColumnsComparisonSql() before the FromSource check,
     * so _timestamp IS still compared here despite TimestampMode::FromSource. The exclusion only
     * applies on the untyped (string-table) branch.
     */
    public function testGetMergeCommandTimestampModeFromSourceWithUserTypesStillComparesTimestamp(): void
    {
        $destination = $this->table('out.c-main', 'dest', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
            $this->col('_timestamp', Bigquery::TYPE_TIMESTAMP),
        ], ['id']);
        $dedup = $this->table('in.c-main', 'dedup_6', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
            $this->col('_timestamp', Bigquery::TYPE_TIMESTAMP),
        ]);
        $options = new BigqueryImportOptions(
            isIncremental: true,
            useTimestamp: false,
            usingTypes: BigqueryImportOptions::USING_TYPES_USER,
            timestampMode: TimestampMode::FromSource,
        );

        $sql = $this->getInstance()->getMergeCommand($dedup, $destination, $options, '2024-01-01 00:00:00');

        self::assertSame(
            'MERGE `out.c-main`.`dest` AS `dest` USING `in.c-main`.`dedup_6` AS `src` ON `dest`.`id` = `src`.`id`  '
            . 'WHEN MATCHED AND (`dest`.`id` IS DISTINCT FROM `src`.`id` '
            . 'OR `dest`.`name` IS DISTINCT FROM `src`.`name` '
            . 'OR `dest`.`_timestamp` IS DISTINCT FROM `src`.`_timestamp`) '
            . 'THEN UPDATE SET `id` = `src`.`id`, `name` = `src`.`name`, `_timestamp` = `src`.`_timestamp` '
            . 'WHEN NOT MATCHED THEN INSERT (`id`, `name`, `_timestamp`) '
            . 'VALUES (`src`.`id`,`src`.`name`,`src`.`_timestamp`)',
            $sql,
        );
    }

    /**
     * Regression check: extracting getInsertColumnsAndValues() out of
     * getInsertAllIntoTargetTableCommand() (to share with getMergeCommand()) must not change its output.
     */
    public function testGetInsertAllIntoTargetTableCommandUnchangedAfterRefactor(): void
    {
        $destination = $this->table('out.c-main', 'dest', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ], ['id']);
        $dedup = $this->table('in.c-main', 'dedup_4', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);
        $options = new BigqueryImportOptions(
            isIncremental: true,
            useTimestamp: true,
            usingTypes: BigqueryImportOptions::USING_TYPES_USER,
        );

        $sql = $this->getInstance()->getInsertAllIntoTargetTableCommand(
            $dedup,
            $destination,
            $options,
            '2024-01-01 00:00:00',
        );

        self::assertSame(
            'INSERT INTO `out.c-main`.`dest` (`id`, `name`, `_timestamp`) '
            . 'SELECT `src`.`id`,`src`.`name`,CAST(\'2024-01-01 00:00:00\' as TIMESTAMP) '
            . 'FROM `in.c-main`.`dedup_4` AS `src`',
            $sql,
        );
    }

    public function testGetInsertAllIntoTargetTableCommandWithSourceCondition(): void
    {
        $source = $this->table('in.c-main', 'stage', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);
        $destination = $this->table('out.c-main', 'dest', [
            $this->col('id', Bigquery::TYPE_INT64),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);
        $options = new BigqueryImportOptions(
            isIncremental: false,
            useTimestamp: true,
            usingTypes: BigqueryImportOptions::USING_TYPES_USER,
        );
        $expectedSql = 'INSERT INTO `out.c-main`.`dest` (`id`, `name`, `_timestamp`) '
            . 'SELECT `src`.`id`,`src`.`name`,CAST(\'2024-01-01\' as TIMESTAMP) '
            . 'FROM `in.c-main`.`stage` AS `src`';
        self::assertSame(
            $expectedSql,
            $this->getInstance()->getInsertAllIntoTargetTableCommand(
                $source,
                $destination,
                $options,
                '2024-01-01',
            ),
        );
        self::assertSame(
            $expectedSql . ' WHERE `src`.`part` IS NULL',
            $this->getInstance()->getInsertAllIntoTargetTableCommand(
                $source,
                $destination,
                $options,
                '2024-01-01',
                '`src`.`part` IS NULL',
            ),
        );
    }

    /**
     * @return Generator<string, array{PartitioningConfig, string}>
     */
    public static function partitionRangeExpressionProvider(): Generator
    {
        yield 'DATE by day' => [
            new PartitioningConfig(new TimePartitioningConfig('DAY', null, 'day'), null, false),
            'SELECT CAST(`unit` AS STRING) AS `range_start`, `partition_count` FROM '
            . '(SELECT `unit`, ROW_NUMBER() OVER (ORDER BY `unit`) AS `unit_number`, '
            . 'COUNT(*) OVER () AS `partition_count` FROM '
            . '(SELECT DISTINCT DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) AS `unit` '
            . 'FROM `in.c-main`.`stage` AS `src`) WHERE `unit` IS NOT NULL) '
            . 'WHERE MOD(`unit_number` - 1, 4000) = 0 ORDER BY `unit_number`',
        ];
        yield 'DATE by month' => [
            new PartitioningConfig(new TimePartitioningConfig('MONTH', null, 'day'), null, false),
            'SELECT CAST(`unit` AS STRING) AS `range_start`, `partition_count` FROM '
            . '(SELECT `unit`, ROW_NUMBER() OVER (ORDER BY `unit`) AS `unit_number`, '
            . 'COUNT(*) OVER () AS `partition_count` FROM '
            . '(SELECT DISTINCT DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), MONTH) AS `unit` '
            . 'FROM `in.c-main`.`stage` AS `src`) WHERE `unit` IS NOT NULL) '
            . 'WHERE MOD(`unit_number` - 1, 4000) = 0 ORDER BY `unit_number`',
        ];
        yield 'DATETIME by hour' => [
            new PartitioningConfig(new TimePartitioningConfig('HOUR', null, 'dt'), null, false),
            'SELECT CAST(`unit` AS STRING) AS `range_start`, `partition_count` FROM '
            . '(SELECT `unit`, ROW_NUMBER() OVER (ORDER BY `unit`) AS `unit_number`, '
            . 'COUNT(*) OVER () AS `partition_count` FROM '
            . '(SELECT DISTINCT DATETIME_TRUNC(SAFE_CAST(`src`.`dt` AS DATETIME), HOUR) AS `unit` '
            . 'FROM `in.c-main`.`stage` AS `src`) WHERE `unit` IS NOT NULL) '
            . 'WHERE MOD(`unit_number` - 1, 4000) = 0 ORDER BY `unit_number`',
        ];
        yield 'TIMESTAMP by day' => [
            new PartitioningConfig(new TimePartitioningConfig('DAY', null, 'ts'), null, false),
            'SELECT CAST(`unit` AS STRING) AS `range_start`, `partition_count` FROM '
            . '(SELECT `unit`, ROW_NUMBER() OVER (ORDER BY `unit`) AS `unit_number`, '
            . 'COUNT(*) OVER () AS `partition_count` FROM '
            . "(SELECT DISTINCT TIMESTAMP_TRUNC(SAFE_CAST(`src`.`ts` AS TIMESTAMP), DAY, 'UTC') AS `unit` "
            . 'FROM `in.c-main`.`stage` AS `src`) WHERE `unit` IS NOT NULL) '
            . 'WHERE MOD(`unit_number` - 1, 4000) = 0 ORDER BY `unit_number`',
        ];
        yield 'integer range' => [
            new PartitioningConfig(null, new RangePartitioningConfig('bucket', '0', '100', '10'), false),
            'SELECT CAST(`unit` AS STRING) AS `range_start`, `partition_count` FROM '
            . '(SELECT `unit`, ROW_NUMBER() OVER (ORDER BY `unit`) AS `unit_number`, '
            . 'COUNT(*) OVER () AS `partition_count` FROM '
            . '(SELECT DISTINCT IF(SAFE_CAST(`src`.`bucket` AS INT64) >= 0 '
            . 'AND SAFE_CAST(`src`.`bucket` AS INT64) < 100, '
            . '0 + DIV(SAFE_CAST(`src`.`bucket` AS INT64) - 0, 10) * 10, NULL) AS `unit` '
            . 'FROM `in.c-main`.`stage` AS `src`) WHERE `unit` IS NOT NULL) '
            . 'WHERE MOD(`unit_number` - 1, 4000) = 0 ORDER BY `unit_number`',
        ];
    }

    #[DataProvider('partitionRangeExpressionProvider')]
    public function testGetSelectPartitionRangeStartsCommand(
        PartitioningConfig $partitioning,
        string $expectedSql,
    ): void {
        $column = PartitionRangeColumn::fromDestination(
            $partitioning,
            self::partitionedTable('out.c-main', 'dest', 'id'),
        );
        self::assertInstanceOf(PartitionRangeColumn::class, $column);

        $sql = $this->getInstance()->getSelectPartitionRangeStartsCommand(
            self::partitionedTable('in.c-main', 'stage', 'id'),
            $column,
            4000,
        );

        self::assertSame($expectedSql, $sql);
    }

    public function testGetPartitionRangeSourceConditions(): void
    {
        $column = PartitionRangeColumn::fromDestination(
            new PartitioningConfig(new TimePartitioningConfig('DAY', null, 'day'), null, false),
            self::partitionedTable('out.c-main', 'dest', 'day'),
        );
        self::assertInstanceOf(PartitionRangeColumn::class, $column);

        self::assertSame([
            '(DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) >= CAST(\'2000-01-01\' AS DATE) '
            . 'AND DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) < CAST(\'2010-12-14\' AS DATE))',
            '(DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) >= CAST(\'2010-12-14\' AS DATE) '
            . 'AND DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) < CAST(\'2021-11-26\' AS DATE))',
            'DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) >= CAST(\'2021-11-26\' AS DATE)',
            'DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) IS NULL',
        ], $this->getInstance()->getPartitionRangeSourceConditions(
            new PartitionRanges($column, ['2000-01-01', '2010-12-14', '2021-11-26'], 3),
        ));
        self::assertSame([
            'DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) >= CAST(\'2000-01-01\' AS DATE)',
            'DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) IS NULL',
        ], $this->getInstance()->getPartitionRangeSourceConditions(
            new PartitionRanges($column, ['2000-01-01'], 1),
        ));
        self::assertSame([
            '(DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) >= CAST(\'2000-01-01\' AS DATE) '
            . 'AND DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) < CAST(\'2010-12-14\' AS DATE))',
            'DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) >= CAST(\'2010-12-14\' AS DATE)',
        ], $this->getInstance()->getPartitionRangeSourceConditions(
            new PartitionRanges($column, ['2000-01-01', '2010-12-14'], 2, hasNullUnit: false),
        ));
    }

    /**
     * @return Generator<string, array{PartitioningConfig, string}>
     */
    public static function hasNullPartitionUnitProvider(): Generator
    {
        yield 'DATE by day' => [
            new PartitioningConfig(new TimePartitioningConfig('DAY', null, 'day'), null, false),
            'SELECT EXISTS(SELECT 1 FROM `in.c-main`.`stage` AS `src` '
            . 'WHERE DATE_TRUNC(SAFE_CAST(`src`.`day` AS DATE), DAY) IS NULL) AS `has_null_unit`',
        ];
        yield 'integer range' => [
            new PartitioningConfig(null, new RangePartitioningConfig('bucket', '0', '100', '10'), false),
            'SELECT EXISTS(SELECT 1 FROM `in.c-main`.`stage` AS `src` '
            . 'WHERE IF(SAFE_CAST(`src`.`bucket` AS INT64) >= 0 '
            . 'AND SAFE_CAST(`src`.`bucket` AS INT64) < 100, '
            . '0 + DIV(SAFE_CAST(`src`.`bucket` AS INT64) - 0, 10) * 10, NULL) IS NULL) AS `has_null_unit`',
        ];
    }

    #[DataProvider('hasNullPartitionUnitProvider')]
    public function testGetSelectHasNullPartitionUnitCommand(
        PartitioningConfig $partitioning,
        string $expectedSql,
    ): void {
        $column = PartitionRangeColumn::fromDestination(
            $partitioning,
            self::partitionedTable('out.c-main', 'dest', 'id'),
        );
        self::assertInstanceOf(PartitionRangeColumn::class, $column);

        self::assertSame($expectedSql, $this->getInstance()->getSelectHasNullPartitionUnitCommand(
            self::partitionedTable('in.c-main', 'stage', 'id'),
            $column,
        ));
    }

    /**
     * @param string[] $values
     */
    private function partitionFilter(
        BigqueryTableDefinition $destination,
        PartitioningConfig $partitioning,
        array $values,
    ): PartitionAwareImportFilter {
        $column = PartitionAwareImportColumn::fromDestination($partitioning, $destination);
        self::assertInstanceOf(PartitionAwareImportColumn::class, $column);
        $filter = PartitionAwareImportFilter::fromDistinctValues(
            $column,
            $values,
            BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT,
        );
        self::assertNotNull($filter);
        return $filter;
    }

    private static function partitionedTable(
        string $schema,
        string $tableName,
        string $partitionColumn,
    ): BigqueryTableDefinition {
        return new BigqueryTableDefinition($schema, $tableName, false, new ColumnCollection([
            new BigqueryColumn('id', new Bigquery(Bigquery::TYPE_STRING)),
            new BigqueryColumn('day', new Bigquery(Bigquery::TYPE_DATE)),
            new BigqueryColumn('ts', new Bigquery(Bigquery::TYPE_TIMESTAMP)),
            new BigqueryColumn('dt', new Bigquery(Bigquery::TYPE_DATETIME)),
            new BigqueryColumn('bucket', new Bigquery(Bigquery::TYPE_INT64)),
        ]), ['id', $partitionColumn]);
    }

    /**
     * String import into a typed destination: the PK join compares CAST(dest AS STRING), but the pruning
     * conjunct must use the bare destination column with typed literals or BigQuery cannot prune.
     */
    public function testPartitionFilterIsAppendedOnBareDestinationColumnForStringTable(): void
    {
        // partition-aware import targets Storage tables, whose primary key columns are REQUIRED
        $destination = $this->table('out.c-main', 'dest', [
            $this->col('id', Bigquery::TYPE_STRING, ['nullable' => false]),
            $this->col('day', Bigquery::TYPE_DATE, ['nullable' => false]),
            $this->col('name', Bigquery::TYPE_STRING),
        ], ['id', 'day']);
        $dedup = $this->table('in.c-main', 'dedup', [
            $this->col('id', Bigquery::TYPE_STRING),
            $this->col('day', Bigquery::TYPE_STRING),
            $this->col('name', Bigquery::TYPE_STRING),
        ]);
        $options = new BigqueryImportOptions(isIncremental: true);
        $filter = $this->partitionFilter(
            $destination,
            new PartitioningConfig(new TimePartitioningConfig('DAY', null, 'day'), null, false),
            ['2024-01-02', '2024-01-01'],
        );
        $builder = $this->getInstance();

        $pk = '`dest`.`id` = COALESCE(`src`.`id`, \'\') '
            . 'AND CAST(`dest`.`day` AS STRING) = COALESCE(`src`.`day`, \'\') ';
        $prune = '`dest`.`day` IN (DATE \'2024-01-01\', DATE \'2024-01-02\')';
        $set = '`id` = COALESCE(`src`.`id`, \'\'), `day` = CAST(COALESCE(`src`.`day`, \'\') AS DATE), '
            . '`name` = COALESCE(`src`.`name`, \'\')';
        $compare = 'COALESCE(`dest`.`id`, \'\') != COALESCE(`src`.`id`, \'\') '
            . 'OR COALESCE(CAST(`dest`.`day` AS STRING), \'\') != COALESCE(`src`.`day`, \'\') '
            . 'OR COALESCE(`dest`.`name`, \'\') != COALESCE(`src`.`name`, \'\')';

        $mergeTail = ' WHEN MATCHED AND (' . $compare . ') THEN UPDATE SET ' . $set
            . ' WHEN NOT MATCHED THEN INSERT (`id`, `day`, `name`) VALUES (CAST(COALESCE(`src`.`id`, \'\') as STRING),'
            . 'CAST(COALESCE(`src`.`day`, \'\') as DATE),CAST(COALESCE(`src`.`name`, \'\') as STRING))';
        $mergeHead = 'MERGE `out.c-main`.`dest` AS `dest` USING `in.c-main`.`dedup` AS `src` ON ' . $pk;
        self::assertSame($mergeHead . $mergeTail, $builder->getMergeCommand($dedup, $destination, $options, 'ts'));
        self::assertSame(
            $mergeHead . 'AND ' . $prune . ' ' . $mergeTail,
            $builder->getMergeCommand($dedup, $destination, $options, 'ts', $filter),
        );
    }

    /**
     * @return Generator<string, array{string, PartitioningConfig, string[], string}>
     */
    public static function partitionConditionProvider(): Generator
    {
        $time = static fn(string $type, string $column) => new PartitioningConfig(
            new TimePartitioningConfig($type, null, $column),
            null,
            false,
        );
        yield 'date, day' => [
            'day',
            $time('DAY', 'day'),
            ['2024-01-02', '2024-01-01'],
            '`dest`.`day` IN (DATE \'2024-01-01\', DATE \'2024-01-02\')',
        ];
        yield 'date, month: exact dates' => [
            'day',
            $time('MONTH', 'day'),
            ['2024-02-15'],
            '`dest`.`day` IN (DATE \'2024-02-15\')',
        ];
        $range = new PartitioningConfig(null, new RangePartitioningConfig('bucket', '-10', '100', '5'), false);
        yield 'integer range: adjacent buckets merge, a gap starts a new range' => [
            'bucket',
            $range,
            ['10', '-5', '0', '15'],
            '((`dest`.`bucket` >= -5 AND `dest`.`bucket` < 5) OR (`dest`.`bucket` >= 10 AND `dest`.`bucket` < 20))',
        ];
        yield 'integer range: out-of-range values add the unpartitioned partition' => [
            'bucket',
            $range,
            ['__UNPARTITIONED__', '95'],
            '((`dest`.`bucket` >= 95 AND `dest`.`bucket` < 100) OR `dest`.`bucket` < -10 OR `dest`.`bucket` >= 100)',
        ];
        yield 'integer range: only out-of-range values' => [
            'bucket',
            $range,
            ['__UNPARTITIONED__'],
            '(`dest`.`bucket` < -10 OR `dest`.`bucket` >= 100)',
        ];
        yield 'integer range: buckets above 2^53 sort as integers and merge' => [
            'bucket',
            new PartitioningConfig(
                null,
                new RangePartitioningConfig('bucket', '9007199254740990', '9007199254741000', '1'),
                false,
            ),
            ['9007199254740993', '9007199254740992', '9007199254740994'],
            '((`dest`.`bucket` >= 9007199254740992 AND `dest`.`bucket` < 9007199254740995))',
        ];
        yield 'integer range: last bucket ends at the range end' => [
            'bucket',
            new PartitioningConfig(null, new RangePartitioningConfig('bucket', '0', '100', '30'), false),
            ['90', '60'],
            '((`dest`.`bucket` >= 60 AND `dest`.`bucket` < 100))',
        ];
        yield 'timestamp, day: range per day in UTC' => [
            'ts',
            $time('DAY', 'ts'),
            ['2024-01-03', '2024-01-01'],
            '((`dest`.`ts` >= TIMESTAMP \'2024-01-01 00:00:00+00\''
            . ' AND `dest`.`ts` < TIMESTAMP \'2024-01-02 00:00:00+00\')'
            . ' OR (`dest`.`ts` >= TIMESTAMP \'2024-01-03 00:00:00+00\''
            . ' AND `dest`.`ts` < TIMESTAMP \'2024-01-04 00:00:00+00\'))',
        ];
        yield 'timestamp, hour' => [
            'ts',
            $time('HOUR', 'ts'),
            ['2024-01-01 23'],
            '((`dest`.`ts` >= TIMESTAMP \'2024-01-01 23:00:00+00\''
            . ' AND `dest`.`ts` < TIMESTAMP \'2024-01-02 00:00:00+00\'))',
        ];
        yield 'datetime, month' => [
            'dt',
            $time('MONTH', 'dt'),
            ['2024-12'],
            '((`dest`.`dt` >= DATETIME \'2024-12-01 00:00:00\' AND `dest`.`dt` < DATETIME \'2025-01-01 00:00:00\'))',
        ];
        yield 'datetime, year: last representable year has no upper bound' => [
            'dt',
            $time('YEAR', 'dt'),
            ['9999', '9998'],
            '((`dest`.`dt` >= DATETIME \'9998-01-01 00:00:00\' AND `dest`.`dt` < DATETIME \'9999-01-01 00:00:00\')'
            . ' OR `dest`.`dt` >= DATETIME \'9999-01-01 00:00:00\')',
        ];
    }

    /**
     * @param string[] $values
     */
    #[DataProvider('partitionConditionProvider')]
    public function testPartitionFilterConditionPerPartitionType(
        string $partitionColumn,
        PartitioningConfig $partitioning,
        array $values,
        string $expectedCondition,
    ): void {
        $destination = self::partitionedTable('out.c-main', 'dest', $partitionColumn);
        $dedup = self::partitionedTable('in.c-main', 'dedup', $partitionColumn);
        $options = new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER);

        self::assertStringContainsString(
            sprintf(
                ' ON `dest`.`id` = `src`.`id` AND `dest`.`%1$s` = `src`.`%1$s` AND %2$s  WHEN MATCHED',
                $partitionColumn,
                $expectedCondition,
            ),
            $this->getInstance()->getMergeCommand(
                $dedup,
                $destination,
                $options,
                'ts',
                $this->partitionFilter($destination, $partitioning, $values),
            ),
        );
    }

    private const PINNED_MERGE_TAIL = ' WHEN MATCHED AND (`dest`.`id` IS DISTINCT FROM `src`.`id`'
        . ' OR `dest`.`day` IS DISTINCT FROM `src`.`day` OR `dest`.`ts` IS DISTINCT FROM `src`.`ts`'
        . ' OR `dest`.`dt` IS DISTINCT FROM `src`.`dt` OR `dest`.`bucket` IS DISTINCT FROM `src`.`bucket`)'
        . ' THEN UPDATE SET `id` = `src`.`id`, `day` = `src`.`day`, `ts` = `src`.`ts`, `dt` = `src`.`dt`,'
        . ' `bucket` = `src`.`bucket` WHEN NOT MATCHED THEN INSERT (`id`, `day`, `ts`, `dt`, `bucket`)'
        . ' VALUES (`src`.`id`,`src`.`day`,`src`.`ts`,`src`.`dt`,`src`.`bucket`)';

    /**
     * Full MERGE strings captured from master before the integer-range change (DMD-3069).
     *
     * @return Generator<string, array{string, PartitioningConfig|null, string[], string}>
     */
    public static function pinnedMergeProvider(): Generator
    {
        $time = static fn(string $type, string $column) => new PartitioningConfig(
            new TimePartitioningConfig($type, null, $column),
            null,
            false,
        );
        $head = static fn(string $column) => 'MERGE `out.c-main`.`dest` AS `dest` USING `in.c-main`.`dedup` AS `src`'
            . ' ON `dest`.`id` = `src`.`id` AND `dest`.`' . $column . '` = `src`.`' . $column . '` ';
        foreach (['day', 'ts', 'dt', 'bucket'] as $column) {
            yield 'no filter, ' . $column => [$column, null, [], $head($column) . self::PINNED_MERGE_TAIL];
        }
        yield 'date, day' => [
            'day',
            $time('DAY', 'day'),
            ['2024-01-02', '2024-01-01'],
            $head('day') . 'AND `dest`.`day` IN (DATE \'2024-01-01\', DATE \'2024-01-02\') ' . self::PINNED_MERGE_TAIL,
        ];
        yield 'date, month' => [
            'day',
            $time('MONTH', 'day'),
            ['2024-02-15'],
            $head('day') . 'AND `dest`.`day` IN (DATE \'2024-02-15\') ' . self::PINNED_MERGE_TAIL,
        ];
        yield 'timestamp, day' => [
            'ts',
            $time('DAY', 'ts'),
            ['2024-01-03', '2024-01-01'],
            $head('ts') . 'AND ((`dest`.`ts` >= TIMESTAMP \'2024-01-01 00:00:00+00\''
            . ' AND `dest`.`ts` < TIMESTAMP \'2024-01-02 00:00:00+00\')'
            . ' OR (`dest`.`ts` >= TIMESTAMP \'2024-01-03 00:00:00+00\''
            . ' AND `dest`.`ts` < TIMESTAMP \'2024-01-04 00:00:00+00\')) ' . self::PINNED_MERGE_TAIL,
        ];
        yield 'timestamp, hour' => [
            'ts',
            $time('HOUR', 'ts'),
            ['2024-01-01 23'],
            $head('ts') . 'AND ((`dest`.`ts` >= TIMESTAMP \'2024-01-01 23:00:00+00\''
            . ' AND `dest`.`ts` < TIMESTAMP \'2024-01-02 00:00:00+00\')) ' . self::PINNED_MERGE_TAIL,
        ];
        yield 'datetime, month' => [
            'dt',
            $time('MONTH', 'dt'),
            ['2024-12'],
            $head('dt') . 'AND ((`dest`.`dt` >= DATETIME \'2024-12-01 00:00:00\''
            . ' AND `dest`.`dt` < DATETIME \'2025-01-01 00:00:00\')) ' . self::PINNED_MERGE_TAIL,
        ];
        yield 'datetime, year: last representable year' => [
            'dt',
            $time('YEAR', 'dt'),
            ['9999', '9998'],
            $head('dt') . 'AND ((`dest`.`dt` >= DATETIME \'9998-01-01 00:00:00\''
            . ' AND `dest`.`dt` < DATETIME \'9999-01-01 00:00:00\')'
            . ' OR `dest`.`dt` >= DATETIME \'9999-01-01 00:00:00\') ' . self::PINNED_MERGE_TAIL,
        ];
    }

    /**
     * @param string[] $values
     */
    #[DataProvider('pinnedMergeProvider')]
    public function testMergeIsByteIdenticalForTimeUnitAndNoFilter(
        string $partitionColumn,
        ?PartitioningConfig $partitioning,
        array $values,
        string $expectedSql,
    ): void {
        $destination = self::partitionedTable('out.c-main', 'dest', $partitionColumn);
        $dedup = self::partitionedTable('in.c-main', 'dedup', $partitionColumn);
        $options = new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER);
        $filter = $partitioning === null ? null : $this->partitionFilter($destination, $partitioning, $values);

        self::assertSame(
            $expectedSql,
            $this->getInstance()->getMergeCommand($dedup, $destination, $options, 'ts', $filter),
        );
    }

    /**
     * @return Generator<string, array{string, PartitioningConfig, string}>
     */
    public static function selectDistinctPartitionValuesProvider(): Generator
    {
        $time = static fn(string $type, string $column) => new PartitioningConfig(
            new TimePartitioningConfig($type, null, $column),
            null,
            false,
        );
        yield 'date' => ['day', $time('DAY', 'day'), 'FORMAT_DATE(\'%E4Y-%m-%d\', SAFE_CAST(`day` AS DATE))'];
        yield 'timestamp, hour' => [
            'ts',
            $time('HOUR', 'ts'),
            'FORMAT_TIMESTAMP(\'%E4Y-%m-%d %H\', SAFE_CAST(`ts` AS TIMESTAMP), \'UTC\')',
        ];
        yield 'datetime, month' => [
            'dt',
            $time('MONTH', 'dt'),
            'FORMAT_DATETIME(\'%E4Y-%m\', SAFE_CAST(`dt` AS DATETIME))',
        ];
    }

    public function testSelectDistinctPartitionValuesOfIntegerRangeAreBucketStarts(): void
    {
        $column = PartitionAwareImportColumn::fromDestination(
            new PartitioningConfig(null, new RangePartitioningConfig('bucket', '0', '100', '10'), false),
            self::partitionedTable('out.c-main', 'dest', 'bucket'),
        );
        self::assertInstanceOf(PartitionAwareImportColumn::class, $column);

        // same bucket expression as the load split (getSelectPartitionRangeStartsCommand)
        $value = 'SAFE_CAST(`src`.`bucket` AS INT64)';
        $bucket = 'IF(' . $value . ' >= 0 AND ' . $value . ' < 100, 0 + DIV(' . $value . ' - 0, 10) * 10, NULL)';
        self::assertSame(
            'SELECT DISTINCT `partition_value` FROM (SELECT IF(' . $value . ' IS NULL, NULL, '
            . 'IFNULL(CAST(' . $bucket . ' AS STRING), \'__UNPARTITIONED__\')) AS `partition_value` '
            . 'FROM `in.c-main`.`dedup` AS `src`) WHERE `partition_value` IS NOT NULL LIMIT 4001',
            $this->getInstance()->getSelectDistinctPartitionValuesCommand(
                self::partitionedTable('in.c-main', 'dedup', 'bucket'),
                $column,
                BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT + 1,
            ),
        );
    }

    /**
     * BigQuery rejects queries over 1 MB; the longest integer-range predicate is the threshold count of
     * non-adjacent buckets with 19-digit bounds on a 64-character column name.
     */
    public function testLongestIntegerRangePartitionFilterStaysUnderQueryLengthLimit(): void
    {
        $columnName = str_repeat('c', 64);
        $destination = new BigqueryTableDefinition('out.c-main', 'dest', false, new ColumnCollection([
            new BigqueryColumn($columnName, new Bigquery(Bigquery::TYPE_INT64)),
        ]), [$columnName]);
        $start = -9_000_000_000_000_000_000;
        $interval = 1_000_000_000_000_000;
        $maxValues = BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT;
        $values = ['__UNPARTITIONED__'];
        for ($i = 0; count($values) < $maxValues; $i += 2) {
            $values[] = (string) ($start + $i * $interval);
        }
        $filter = $this->partitionFilter(
            $destination,
            new PartitioningConfig(
                null,
                new RangePartitioningConfig($columnName, (string) $start, '-1000000000000000000', (string) $interval),
                false,
            ),
            $values,
        );
        self::assertSame($maxValues, $filter->partitionCount());

        $sql = $this->getInstance()->getMergeCommand(
            new BigqueryTableDefinition('in.c-main', 'dedup', false, new ColumnCollection([
                new BigqueryColumn($columnName, new Bigquery(Bigquery::TYPE_INT64)),
            ]), []),
            $destination,
            new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER),
            'ts',
            $filter,
        );
        self::assertSame($maxValues - 1, substr_count($sql, ' AND `dest`.`' . $columnName . '` < '));
        self::assertLessThan(1024 * 1024, strlen($sql));
    }

    #[DataProvider('selectDistinctPartitionValuesProvider')]
    public function testSelectDistinctPartitionValuesReadsWholeSourceTable(
        string $partitionColumn,
        PartitioningConfig $partitioning,
        string $expectedValueSql,
    ): void {
        $column = PartitionAwareImportColumn::fromDestination(
            $partitioning,
            self::partitionedTable('out.c-main', 'dest', $partitionColumn),
        );
        self::assertInstanceOf(PartitionAwareImportColumn::class, $column);

        self::assertSame(
            'SELECT DISTINCT `partition_value` FROM (SELECT ' . $expectedValueSql
            . ' AS `partition_value` FROM `in.c-main`.`dedup`) WHERE `partition_value` IS NOT NULL LIMIT 4001',
            $this->getInstance()->getSelectDistinctPartitionValuesCommand(
                self::partitionedTable('in.c-main', 'dedup', $partitionColumn),
                $column,
                BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT + 1,
            ),
        );
    }
}
