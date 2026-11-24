<?php

declare(strict_types=1);

namespace Tests\Keboola\Db\ImportExportFunctional\Bigquery\ToFinal;

use DateTimeImmutable;
use DateTimeZone;
use Generator;
use Keboola\Db\ImportExport\Backend\Bigquery\BigqueryImportOptions;
use Keboola\Db\ImportExport\Backend\Bigquery\BigqueryInputDataException;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\FullImporter;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\IncrementalImporter;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionAwareImportColumn;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionAwareImportDecision;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\PartitionAwareImportFilter;
use Keboola\Db\ImportExport\Backend\Bigquery\ToFinalTable\SqlBuilder;
use Keboola\Db\ImportExport\Backend\Bigquery\ToStage\StageTableDefinitionFactory;
use Keboola\Db\ImportExport\Backend\Bigquery\ToStage\ToStageImporter;
use Keboola\Db\ImportExport\Backend\ImportState;
use Keboola\Db\ImportExport\Backend\TimestampMode;
use Keboola\Db\ImportExport\ImportOptions;
use Keboola\Db\ImportExport\Storage;
use Keboola\TableBackendUtils\Connection\Bigquery\Retry;
use Keboola\TableBackendUtils\Escaping\Bigquery\BigqueryQuote;
use Keboola\TableBackendUtils\Table\Bigquery\BigqueryTableDefinition;
use Keboola\TableBackendUtils\Table\Bigquery\BigqueryTableQueryBuilder;
use Keboola\TableBackendUtils\Table\Bigquery\BigqueryTableReflection;
use PHPUnit\Framework\Attributes\DataProvider;
use Psr\Log\NullLogger;
use Tests\Keboola\Db\ImportExportFunctional\Bigquery\BigqueryBaseTestCase;
use Tests\Keboola\Db\ImportExportFunctional\Bigquery\FailingRangedInsertBigQueryClient;
use Tests\Keboola\Db\ImportExportFunctional\Bigquery\FailingRangedMergeBigQueryClient;
use Throwable;

class IncrementalImportTest extends BigqueryBaseTestCase
{
    protected static function getBigqueryIncrementalImportOptions(
        int $skipLines = ImportOptions::SKIP_FIRST_LINE,
    ): BigqueryImportOptions {
        return new BigqueryImportOptions(
            [],
            true,
            true,
            $skipLines,
            BigqueryImportOptions::USING_TYPES_STRING,
        );
    }

    protected function setUp(): void
    {
        parent::setUp();
        $this->cleanDatabase($this->getDestinationDbName());
        $this->createDatabase($this->getDestinationDbName());

        $this->cleanDatabase($this->getSourceDbName());
        $this->createDatabase($this->getSourceDbName());
    }

    public static function incrementalPartitionLimitSplitProvider(): Generator
    {
        yield 'DATE by day, typed, no primary key' => [
            'DATE',
            'PARTITION BY `part`',
            "DATE_ADD(DATE '2000-01-01', INTERVAL n DAY)",
            BigqueryImportOptions::USING_TYPES_USER,
            [],
            ['NULL'],
        ];
        yield 'DATE by day, typed, primary key' => [
            'DATE',
            'PARTITION BY `part`',
            "DATE_ADD(DATE '2000-01-01', INTERVAL n DAY)",
            BigqueryImportOptions::USING_TYPES_USER,
            ['id'],
            ['NULL'],
        ];
        yield 'DATE by day, string source, primary key' => [
            'DATE',
            'PARTITION BY `part`',
            "DATE_ADD(DATE '2000-01-01', INTERVAL n DAY)",
            BigqueryImportOptions::USING_TYPES_STRING,
            ['id'],
            [],
        ];
        yield 'TIMESTAMP by hour, typed, primary key' => [
            'TIMESTAMP',
            'PARTITION BY TIMESTAMP_TRUNC(`part`, HOUR)',
            "TIMESTAMP_ADD(TIMESTAMP '2020-01-01 00:00:00+00', INTERVAL n HOUR)",
            BigqueryImportOptions::USING_TYPES_USER,
            ['id'],
            ['NULL'],
        ];
        yield 'INT64 integer range, typed, primary key' => [
            'INT64',
            'PARTITION BY RANGE_BUCKET(`part`, GENERATE_ARRAY(0, 50000, 10))',
            'n * 10',
            BigqueryImportOptions::USING_TYPES_USER,
            ['id'],
            ['NULL', '-5'],
        ];
    }

    /**
     * @param BigqueryImportOptions::USING_TYPES_* $usingTypes
     * @param string[] $primaryKeys
     * @param string[] $extraSourceValues
     */
    #[DataProvider('incrementalPartitionLimitSplitProvider')]
    public function testIncrementalLoadSplitsLoadOverPartitionLimit(
        string $partitionType,
        string $partitionBy,
        string $valueExpression,
        string $usingTypes,
        array $primaryKeys,
        array $extraSourceValues,
    ): void {
        [$source, $destination] = $this->createIncrementalPartitionLimitTables(
            $partitionType,
            $partitionBy,
            $valueExpression,
            $usingTypes,
            $primaryKeys,
            $extraSourceValues,
        );

        $result = (new IncrementalImporter($this->bqClient))->importToTable(
            $source,
            $destination,
            new BigqueryImportOptions(isIncremental: true, usingTypes: $usingTypes),
            new ImportState($source->getTableName()),
        );

        $destinationTable = sprintf(
            '%s.`split_dest`',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
        );
        $sourceTable = sprintf(
            '%s.`split_source`',
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
        );
        $sourceCount = 5000 + count($extraSourceValues);
        $keptOldRows = $primaryKeys === [] ? 2 : 1;
        $row = (array) $this->bqClient->runQuery($this->bqClient->query(
            sprintf('SELECT COUNT(*) AS `count` FROM %s', $destinationTable),
        ))->getIterator()->current();
        assert(is_int($row['count']) || is_string($row['count']));
        self::assertSame($sourceCount + $keptOldRows, (int) $row['count']);
        $row = (array) $this->bqClient->runQuery($this->bqClient->query(
            sprintf('SELECT COUNT(*) AS `count` FROM %s', $sourceTable),
        ))->getIterator()->current();
        assert(is_int($row['count']) || is_string($row['count']));
        self::assertSame($sourceCount, (int) $row['count']);
        $row = (array) $this->bqClient->runQuery($this->bqClient->query(
            sprintf("SELECT COUNT(*) AS `count` FROM %s WHERE `value` = 'old'", $destinationTable),
        ))->getIterator()->current();
        assert(is_int($row['count']) || is_string($row['count']));
        self::assertSame($keptOldRows, (int) $row['count']);
        $row = (array) $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'SELECT COUNT(*) AS `count` FROM ('
                . 'SELECT `id`, CAST(`part` AS STRING) AS `part` FROM %s '
                . 'EXCEPT DISTINCT SELECT `id`, CAST(`part` AS STRING) FROM %s)',
            $sourceTable,
            $destinationTable,
        )))->getIterator()->current();
        assert(is_int($row['count']) || is_string($row['count']));
        self::assertSame(0, (int) $row['count']);
        self::assertContains('partitionRanges', array_column($result->getTimers(), 'name'));
    }

    public static function incrementalSplitFailureProvider(): Generator
    {
        yield 'no primary key' => [
            [],
            FailingRangedInsertBigQueryClient::class,
            'Injected failure in a ranged insert.',
        ];
        yield 'primary key' => [['id'], FailingRangedMergeBigQueryClient::class, 'Injected failure in a ranged merge.'];
    }

    /**
     * @param string[] $primaryKeys
     * @param class-string<FailingRangedInsertBigQueryClient|FailingRangedMergeBigQueryClient> $failingClientClass
     */
    #[DataProvider('incrementalSplitFailureProvider')]
    public function testIncrementalLoadSplitFailureInSecondRangeKeepsDestination(
        array $primaryKeys,
        string $failingClientClass,
        string $expectedMessage,
    ): void {
        [$source, $destination] = $this->createIncrementalPartitionLimitTables(
            'DATE',
            'PARTITION BY `part`',
            "DATE_ADD(DATE '2000-01-01', INTERVAL n DAY)",
            BigqueryImportOptions::USING_TYPES_USER,
            $primaryKeys,
            [],
        );
        $failingClient = new $failingClientClass(
            [
                'keyFile' => self::getBqCredentials(),
                'restRetryFunction' => Retry::getRestRetryFunction(new NullLogger(), true),
            ],
            2,
        );

        try {
            (new IncrementalImporter($failingClient))->importToTable(
                $source,
                $destination,
                new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER),
                new ImportState($source->getTableName()),
            );
            self::fail('The import must fail in the second range.');
        } catch (Throwable $e) {
            self::assertStringContainsString($expectedMessage, $e->getMessage());
        }

        $rows = $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'SELECT `id`, `value` FROM %s.`split_dest` ORDER BY `id`',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
        )));
        self::assertSame(
            [
                ['id' => 'old-1', 'value' => 'old'],
                ['id' => 'row-0', 'value' => 'old'],
            ],
            iterator_to_array($rows->getIterator(), false),
        );
    }

    public function testIncrementalLoadOverTablePartitionLimitFails(): void
    {
        [$source, $destination] = $this->createIncrementalPartitionLimitTables(
            'DATE',
            'PARTITION BY `part`',
            "DATE_ADD(DATE '2000-01-01', INTERVAL n DAY)",
            BigqueryImportOptions::USING_TYPES_USER,
            [],
            [],
            10001,
        );

        try {
            (new IncrementalImporter($this->bqClient))->importToTable(
                $source,
                $destination,
                new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER),
                new ImportState($source->getTableName()),
            );
            self::fail('The import must fail on the table partition limit.');
        } catch (BigqueryInputDataException $e) {
            self::assertStringContainsString('The load holds 10001 partitions', $e->getMessage());
            self::assertStringContainsString('Partition the table by MONTH instead of DAY.', $e->getMessage());
        }

        $rows = $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'SELECT `id`, `value` FROM %s.`split_dest` ORDER BY `id`',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
        )));
        self::assertSame(
            [
                ['id' => 'old-1', 'value' => 'old'],
                ['id' => 'row-0', 'value' => 'old'],
            ],
            iterator_to_array($rows->getIterator(), false),
        );
    }

    public function testIncrementalLoadOverTablePartitionLimitSkipsCheckWhenPartitionsExpire(): void
    {
        [$source, $destination] = $this->createIncrementalPartitionLimitTables(
            'DATE',
            'PARTITION BY `part` OPTIONS (partition_expiration_days = 30)',
            "DATE_ADD(DATE '2000-01-01', INTERVAL n DAY)",
            BigqueryImportOptions::USING_TYPES_USER,
            [],
            [],
            10001,
        );

        try {
            (new IncrementalImporter($this->bqClient))->importToTable(
                $source,
                $destination,
                new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER),
                new ImportState($source->getTableName()),
            );
        } catch (Throwable $e) {
            // BigQuery may still refuse the load; only the source check must not fire
            self::assertStringNotContainsString('The load holds', $e->getMessage());
        }
        $this->addToAssertionCount(1);
    }

    public function testIncrementalLoadTakingTableOverPartitionLimitFails(): void
    {
        $destinationSchema = BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName());
        $sourceSchema = BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName());
        $valueExpression = "DATE_ADD(DATE '2000-01-01', INTERVAL n DAY)";

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.`split_dest` (`id` STRING NOT NULL, `part` DATE, `value` STRING) PARTITION BY `part`',
            $destinationSchema,
        )));
        // one statement can create at most 4,000 partitions
        foreach ([[0, 3999], [4000, 7999], [8000, 9499]] as [$from, $to]) {
            $this->bqClient->runQuery($this->bqClient->query(sprintf(
                'INSERT INTO %s.`split_dest` (`id`, `part`, `value`) '
                    . "SELECT CONCAT('old-', CAST(n AS STRING)), %s, 'old' "
                    . 'FROM UNNEST(GENERATE_ARRAY(%d, %d)) AS n',
                $destinationSchema,
                $valueExpression,
                $from,
                $to,
            )));
        }
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.`split_source` (`id` STRING, `part` DATE, `value` STRING)',
            $sourceSchema,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'INSERT INTO %s.`split_source` (`id`, `part`, `value`) '
                . "SELECT CONCAT('row-', CAST(n AS STRING)), %s, 'new' "
                . 'FROM UNNEST(GENERATE_ARRAY(9500, 10499)) AS n',
            $sourceSchema,
            $valueExpression,
        )));

        /** @var BigqueryTableDefinition $destination */
        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            'split_dest',
        ))->getTableDefinition();
        $destination = $this->cloneDefinitionWithDedupCol($destination, []);
        /** @var BigqueryTableDefinition $source */
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            'split_source',
        ))->getTableDefinition();

        try {
            (new IncrementalImporter($this->bqClient))->importToTable(
                $source,
                $destination,
                new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER),
                new ImportState($source->getTableName()),
            );
            self::fail('The import must fail on the table partition limit.');
        } catch (BigqueryInputDataException $e) {
            self::assertStringContainsString('exceeding limit 10000', $e->getMessage());
            self::assertStringContainsString('Use a coarser partitioning', $e->getMessage());
        }

        $row = (array) $this->bqClient->runQuery($this->bqClient->query(
            sprintf('SELECT COUNT(*) AS `count` FROM %s.`split_dest`', $destinationSchema),
        ))->getIterator()->current();
        assert(is_int($row['count']) || is_string($row['count']));
        self::assertSame(9500, (int) $row['count']);
    }

    /**
     * @param BigqueryImportOptions::USING_TYPES_* $usingTypes
     * @param string[] $primaryKeys
     * @param string[] $extraSourceValues
     * @return array{BigqueryTableDefinition, BigqueryTableDefinition}
     */
    private function createIncrementalPartitionLimitTables(
        string $partitionType,
        string $partitionBy,
        string $valueExpression,
        string $usingTypes,
        array $primaryKeys,
        array $extraSourceValues,
        int $sourcePartitions = 5000,
    ): array {
        $destinationSchema = BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName());
        $sourceSchema = BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName());
        $sourceType = $usingTypes === BigqueryImportOptions::USING_TYPES_STRING ? 'STRING' : $partitionType;

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.`split_dest` (`id` STRING NOT NULL, `part` %s, `value` STRING) %s',
            $destinationSchema,
            $partitionType,
            $partitionBy,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'INSERT INTO %s.`split_dest` (`id`, `part`, `value`) '
                . "SELECT `id`, %s, 'old' FROM UNNEST([0]) AS n "
                . "CROSS JOIN UNNEST(['old-1', 'row-0']) AS `id`",
            $destinationSchema,
            $valueExpression,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.`split_source` (`id` STRING, `part` %s, `value` STRING)',
            $sourceSchema,
            $sourceType,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'INSERT INTO %s.`split_source` (`id`, `part`, `value`) '
                . "SELECT CONCAT('row-', CAST(n AS STRING)), CAST(%s AS %s), 'new' "
                . 'FROM UNNEST(GENERATE_ARRAY(0, %d)) AS n',
            $sourceSchema,
            $valueExpression,
            $sourceType,
            $sourcePartitions - 1,
        )));
        foreach ($extraSourceValues as $index => $value) {
            $this->bqClient->runQuery($this->bqClient->query(sprintf(
                'INSERT INTO %s.`split_source` (`id`, `part`, `value`) '
                    . "VALUES ('row-extra-%d', CAST(%s AS %s), 'new')",
                $sourceSchema,
                $index,
                $value,
                $sourceType,
            )));
        }

        /** @var BigqueryTableDefinition $destination */
        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            'split_dest',
        ))->getTableDefinition();
        $destination = $this->cloneDefinitionWithDedupCol($destination, $primaryKeys);
        /** @var BigqueryTableDefinition $source */
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            'split_source',
        ))->getTableDefinition();

        return [$source, $destination];
    }

    /**
     * @return Generator<string, array<mixed>>
     */
    public static function incrementalImportData(): Generator
    {
        $accountsStub = static::getParseCsvStub('expectation.tw_accounts.increment.csv');
        $accountsNoDedupStub = static::getParseCsvStub('expectation.tw_accounts.increment.nodedup.csv');
        $multiPKStub = static::getParseCsvStub('expectation.multi-pk_not-null.increment.csv');

        yield 'simple no dedup' => [
            static::getSourceInstance(
                'tw_accounts.csv',
                $accountsNoDedupStub->getColumns(),
                false,
                false,
                ['id'],
            ),
            static::getSimpleImportOptions(),
            static::getSourceInstance(
                'tw_accounts.increment.csv',
                $accountsNoDedupStub->getColumns(),
                false,
                false,
                ['id'],
            ),
            static::getBigqueryIncrementalImportOptions(),
            [static::getDestinationDbName(), 'accounts-3'],
            $accountsNoDedupStub->getRows(),
            4,
            self::TABLE_ACCOUNTS_3,
            [],
        ];
        yield 'simple' => [
            static::getSourceInstance(
                'tw_accounts.csv',
                $accountsStub->getColumns(),
                false,
                false,
                ['id'],
            ),
            static::getSimpleImportOptions(),
            static::getSourceInstance(
                'tw_accounts.increment.csv',
                $accountsStub->getColumns(),
                false,
                false,
                ['id'],
            ),
            static::getBigqueryIncrementalImportOptions(),
            [static::getDestinationDbName(), 'accounts-3'],
            $accountsStub->getRows(),
            3, // 4 rows in CSV but id=18 is duplicated, so 3 unique PKs
            self::TABLE_ACCOUNTS_3,
            ['id'],
        ];
        yield 'simple no timestamp' => [
            static::getSourceInstance(
                'tw_accounts.csv',
                $accountsStub->getColumns(),
                false,
                false,
                ['id'],
            ),
            new BigqueryImportOptions(
                [],
                false,
                false, // disable timestamp
                ImportOptions::SKIP_FIRST_LINE,
            ),
            static::getSourceInstance(
                'tw_accounts.increment.csv',
                $accountsStub->getColumns(),
                false,
                false,
                ['id'],
            ),
            new BigqueryImportOptions(
                [],
                true, // incremental
                false, // disable timestamp
                ImportOptions::SKIP_FIRST_LINE,
            ),
            [static::getDestinationDbName(), self::TABLE_ACCOUNTS_WITHOUT_TS],
            $accountsStub->getRows(),
            3, // 4 rows in CSV but id=18 is duplicated, so 3 unique PKs
            self::TABLE_ACCOUNTS_WITHOUT_TS,
            ['id'],
        ];
        yield 'multi pk' => [
            static::getSourceInstance(
                'multi-pk_not-null.csv',
                $multiPKStub->getColumns(),
                false,
                false,
                ['VisitID', 'Value', 'MenuItem'],
            ),
            static::getSimpleImportOptions(),
            static::getSourceInstance(
                'multi-pk_not-null.increment.csv',
                $multiPKStub->getColumns(),
                false,
                false,
                ['VisitID', 'Value', 'MenuItem'],
            ),
            static::getBigqueryIncrementalImportOptions(),
            [static::getDestinationDbName(), self::TABLE_MULTI_PK_WITH_TS],
            $multiPKStub->getRows(),
            3,
            self::TABLE_MULTI_PK_WITH_TS,
            ['VisitID', 'Value', 'MenuItem'],
        ];
    }

    /**
     * @param string[]     $table
     * @param string[]     $dedupCols
     * @param array<mixed> $expected
     */
    #[DataProvider('incrementalImportData')]
    public function testIncrementalImport(
        Storage\SourceInterface $fullLoadSource,
        BigqueryImportOptions $fullLoadOptions,
        Storage\SourceInterface $incrementalSource,
        BigqueryImportOptions $incrementalOptions,
        array $table,
        array $expected,
        int $expectedImportedRowCount,
        string $tablesToInit,
        array $dedupCols,
    ): void {
        $this->initTable($tablesToInit);

        [$schemaName, $tableName] = $table;
        /** @var BigqueryTableDefinition $destination */
        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $schemaName,
            $tableName,
        ))->getTableDefinition();
        // update PK
        $destination = $this->cloneDefinitionWithDedupCol($destination, $dedupCols);

        $toStageImporter = new ToStageImporter($this->bqClient);
        $fullImporter = new FullImporter($this->bqClient);
        $incrementalImporter = new IncrementalImporter($this->bqClient);

        $fullLoadStagingTable = StageTableDefinitionFactory::createStagingTableDefinition(
            $destination,
            $fullLoadSource->getColumnsNames(),
        );
        $incrementalLoadStagingTable = StageTableDefinitionFactory::createStagingTableDefinition(
            $destination,
            $incrementalSource->getColumnsNames(),
        );

        try {
            // full load
            $qb = new BigqueryTableQueryBuilder();
            $this->bqClient->runQuery(
                $this->bqClient->query(
                    $qb->getCreateTableCommandFromDefinition($fullLoadStagingTable),
                ),
            );

            $importState = $toStageImporter->importToStagingTable(
                $fullLoadSource,
                $fullLoadStagingTable,
                $fullLoadOptions,
            );
            $fullImporter->importToTable(
                $fullLoadStagingTable,
                $destination,
                $fullLoadOptions,
                $importState,
            );
            // incremental load
            $qb = new BigqueryTableQueryBuilder();
            $this->bqClient->runQuery(
                $this->bqClient->query(
                    $qb->getCreateTableCommandFromDefinition($incrementalLoadStagingTable),
                ),
            );
            $importState = $toStageImporter->importToStagingTable(
                $incrementalSource,
                $incrementalLoadStagingTable,
                $incrementalOptions,
            );
            $result = $incrementalImporter->importToTable(
                $incrementalLoadStagingTable,
                $destination,
                $incrementalOptions,
                $importState,
            );
        } finally {
            $this->bqClient->runQuery(
                $this->bqClient->query(
                    (new SqlBuilder())->getDropTableIfExistsCommand(
                        $fullLoadStagingTable->getSchemaName(),
                        $fullLoadStagingTable->getTableName(),
                    ),
                ),
            );
            $this->bqClient->runQuery(
                $this->bqClient->query(
                    (new SqlBuilder())->getDropTableIfExistsCommand(
                        $incrementalLoadStagingTable->getSchemaName(),
                        $incrementalLoadStagingTable->getTableName(),
                    ),
                ),
            );
        }

        self::assertEquals($expectedImportedRowCount, $result->getImportedRowsCount());

        /** @var BigqueryTableDefinition $destination */
        $this->assertBigqueryTableEqualsExpected(
            $fullLoadSource,
            $destination,
            $incrementalOptions,
            $expected,
            0,
        );
    }

    public static function incrementalImportTimestampBehavior(): Generator
    {
        yield 'import typed table, timestamp update always `no feature`' => [
            'features' => [],
            'expectedContent' => [
                [
                    'id'=> 1,
                    'name'=> 'change',
                    'price'=> '100',
                    'isDeleted'=> 0,
                    '_timestamp'=> '2022-02-02 00:00:00',
                ],
                [
                    'id'=> 2,
                    'name'=> 'test2',
                    'price'=> '200',
                    'isDeleted'=> 0,
                    '_timestamp'=> '2021-01-01 00:00:00',
                ],
                [
                    'id'=> 3,
                    'name'=> 'test3',
                    'price'=> '300',
                    'isDeleted'=> 0,
                    '_timestamp'=> '2021-01-01 00:00:00', // no change, no timestamp update
                ],
                [
                    'id'=> 4,
                    'name'=> 'test4',
                    'price'=> '400',
                    'isDeleted'=> 0,
                    '_timestamp'=> '2022-02-02 00:00:00',
                ],
            ],
        ];
    }

    /**
     * @param string[]     $features
     * @param array<mixed> $expectedContent
     */
    #[DataProvider('incrementalImportTimestampBehavior')]
    public function testImportTimestampBehavior(array $features, array $expectedContent): void
    {
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.%s
            (
              `id` INT64 NOT NULL,
              `name` STRING(50),
              `price` DECIMAL,
              `isDeleted` INT64,
              `_timestamp` TIMESTAMP
           )',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier(self::TABLE_TRANSLATIONS),
        ),),);
        $this->bqClient->dataset($this->getDestinationDbName())->table(self::TABLE_TRANSLATIONS)->update(
            [
                'tableConstraints' => [
                    'primaryKey' => [
                        'columns' => 'id',
                    ],
                ],
            ],
        );
        $this->initTable(self::TABLE_TRANSLATIONS, $this->getSourceDbName());
        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            self::TABLE_TRANSLATIONS,
        ))->getTableDefinition();
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            self::TABLE_TRANSLATIONS,
        ))->getTableDefinition();

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            <<<SQL
INSERT INTO %s.%s (`id`, `name`, `price`, `isDeleted`) VALUES
(1, 'change', 100, 0),
(3, 'test3', 300, 0),
(4, 'test4', 400, 0)
SQL,
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier(self::TABLE_TRANSLATIONS),
        ),),);
        $this->bqClient->runQuery(
            $this->bqClient->query(
                sprintf(
                    <<<SQL
INSERT INTO %s.%s (`id`, `name`, `price`, `isDeleted`, `_timestamp`) VALUES
(1, 'test', 100, 0, '2021-01-01 00:00:00'),
(2, 'test2', 200, 0, '2021-01-01 00:00:00'),
(3, 'test3', 300, 0, '2021-01-01 00:00:00')
SQL,
                    BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
                    BigqueryQuote::quoteSingleIdentifier(self::TABLE_TRANSLATIONS),
                ),
            ),
        );

        $state = new ImportState($destination->getTableName());
        (new IncrementalImporter(
            $this->bqClient,
            new DateTimeImmutable('2022-02-02 00:00:00', new DateTimeZone('UTC')),
        )
        )->importToTable(
            $source,
            $destination,
            new BigqueryImportOptions(
                isIncremental: true,
                useTimestamp: true,
                usingTypes: BigqueryImportOptions::USING_TYPES_USER,
                features: $features,
            ),
            $state,
        );

        $destinationContent = $this->fetchTable($this->getDestinationDbName(), self::TABLE_TRANSLATIONS);
        $this->assertEqualsCanonicalizing($expectedContent, $destinationContent);
    }

    /**
     * Test documenting non-deterministic deduplication behavior with duplicate primary keys.
     *
     * KNOWN LIMITATION: When source table contains multiple rows with identical PK values,
     * the deduplication keeps ANY_VALUE() of the row per PK, so which duplicate survives is
     * non-deterministic.
     *
     * This test verifies that:
     * 1. Deduplication does occur (only unique PK rows remain)
     * 2. The behavior is currently non-deterministic (may pick different rows on different runs)
     */
    public function testDeduplicationWithDuplicatePKsIsNonDeterministic(): void
    {
        $tableName = 'test_dedup_nondeterministic';

        // Create destination table with PK
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.%s
            (
              `id` INT64 NOT NULL,
              `name` STRING(50) NOT NULL,
              `value` STRING(100),
              `_timestamp` TIMESTAMP
           )',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        ),),);
        $this->bqClient->dataset($this->getDestinationDbName())->table($tableName)->update(
            [
                'tableConstraints' => [
                    'primaryKey' => [
                        'columns' => ['id', 'name'],
                    ],
                ],
            ],
        );

        // Create source table with duplicate PK rows
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.%s
            (
              `id` INT64,
              `name` STRING(50),
              `value` STRING(100)
           )',
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        ),),);

        // Insert data with duplicate PKs - different non-PK values
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            <<<SQL
INSERT INTO %s.%s (`id`, `name`, `value`) VALUES
(1, 'Alice', 'value1'),
(2, 'Bob', 'value2'),
(1, 'Alice', 'value1_duplicate'),
(2, 'Bob', 'value2_duplicate')
SQL,
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        ),),);

        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            $tableName,
        ))->getTableDefinition();
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            $tableName,
        ))->getTableDefinition();

        $importOptions = new BigqueryImportOptions(
            isIncremental: true,
            useTimestamp: true,
            usingTypes: BigqueryImportOptions::USING_TYPES_USER,
        );

        $state = new ImportState($destination->getTableName());
        $result = (new IncrementalImporter($this->bqClient))->importToTable(
            $source,
            $destination,
            $importOptions,
            $state,
        );

        // Verify deduplication occurred - should have exactly 2 rows (one per unique PK)
        $destinationData = $this->bqClient->runQuery(
            $this->bqClient->query(
                sprintf(
                    'SELECT `id`, `name`, `value` FROM %s.%s ORDER BY `id`, `name`',
                    BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
                    BigqueryQuote::quoteSingleIdentifier($tableName),
                ),
            ),
        );

        $rows = [];
        foreach ($destinationData as $row) {
            assert(is_array($row));
            $rows[] = $row;
        }

        // Verify exactly 2 rows remain (deduplication worked)
        $this->assertCount(2, $rows, 'Deduplication should reduce 4 rows to 2 unique PK rows');

        // Verify correct PK combinations exist
        $this->assertEquals(1, $rows[0]['id']);
        $this->assertEquals('Alice', $rows[0]['name']);
        $this->assertEquals(2, $rows[1]['id']);
        $this->assertEquals('Bob', $rows[1]['name']);

        // Note: We do NOT assert which 'value' was selected (value1 vs value1_duplicate)
        // because the current implementation is non-deterministic
        $this->assertContains(
            $rows[0]['value'],
            ['value1', 'value1_duplicate'],
            'Value should be one of the duplicate options (non-deterministic selection)',
        );
        $this->assertContains(
            $rows[1]['value'],
            ['value2', 'value2_duplicate'],
            'Value should be one of the duplicate options (non-deterministic selection)',
        );
    }

    public function testIncrementalLoadWithTimestampFromSource(): void
    {
        $tableName = 'test_timestamp_from_source';

        // 1. Create destination table with _timestamp column (typed table)
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.%s
            (
              `id` INT64 NOT NULL,
              `name` STRING(50),
              `value` STRING(100),
              `_timestamp` TIMESTAMP
           )',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        ),),);
        $this->bqClient->dataset($this->getDestinationDbName())->table($tableName)->update(
            [
            'tableConstraints' => [
                'primaryKey' => ['columns' => 'id'],
            ],
            ],
        );

        // 2. Pre-populate destination with initial data
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            <<<SQL
INSERT INTO %s.%s (`id`, `name`, `value`, `_timestamp`) VALUES
(1, 'row1', 'old1', '2020-01-01 00:00:00'),
(2, 'row2', 'old2', '2020-01-01 00:00:00'),
(3, 'row3', 'old3', '2020-01-01 00:00:00')
SQL,
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        ),),);

        // 3. Create source table WITH _timestamp column
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.%s
            (
              `id` INT64,
              `name` STRING(50),
              `value` STRING(100),
              `_timestamp` TIMESTAMP
           )',
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        ),),);

        // 4. Populate source with explicit timestamps (NOT current time)
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            <<<SQL
INSERT INTO %s.%s (`id`, `name`, `value`, `_timestamp`) VALUES
(1, 'row1', 'new1', '2023-06-15 12:00:00'),
(3, 'row3', 'old3', '2023-06-15 12:00:00'),
(4, 'row4', 'val4', '2023-06-15 12:00:00')
SQL,
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        ),),);

        // 5. Get table definitions
        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            $tableName,
        ))->getTableDefinition();
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            $tableName,
        ))->getTableDefinition();

        // 6. Run IncrementalImporter with TimestampMode::FromSource
        $state = new ImportState($destination->getTableName());
        (new IncrementalImporter($this->bqClient))->importToTable(
            $source,
            $destination,
            new BigqueryImportOptions(
                isIncremental: true,
                useTimestamp: false,
                usingTypes: BigqueryImportOptions::USING_TYPES_USER,
                timestampMode: TimestampMode::FromSource,
            ),
            $state,
        );

        // 7. Verify results
        // Row 1: data changed (old1 -> new1), timestamp from source
        // Row 2: not in source, keeps original timestamp
        // Row 3: data unchanged, but timestamp column IS compared (USING_TYPES_USER compares all columns),
        //        so row is updated with source timestamp
        // Row 4: new row, inserted with source timestamp
        $expectedContent = [
            ['id' => 1, 'name' => 'row1', 'value' => 'new1', '_timestamp' => '2023-06-15 12:00:00'],
            ['id' => 2, 'name' => 'row2', 'value' => 'old2', '_timestamp' => '2020-01-01 00:00:00'],
            ['id' => 3, 'name' => 'row3', 'value' => 'old3', '_timestamp' => '2023-06-15 12:00:00'],
            ['id' => 4, 'name' => 'row4', 'value' => 'val4', '_timestamp' => '2023-06-15 12:00:00'],
        ];

        $destinationContent = $this->fetchTable($this->getDestinationDbName(), $tableName);
        $this->assertEqualsCanonicalizing($expectedContent, $destinationContent);
    }

    /**
     * A column added to an existing BigQuery table holds NULL on the existing rows, because BigQuery
     * cannot add a REQUIRED column or one with a DEFAULT. An incoming value must replace that NULL,
     * while an incoming empty value counts as unchanged and leaves the row and its _timestamp alone.
     */
    public function testIncrementalImportIntoStringTableUpdatesNullInAddedColumn(): void
    {
        $tableName = 'string_table_added_column';
        $destinationTable = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );
        $sourceTable = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` STRING NOT NULL, `val` STRING NOT NULL, `_timestamp` TIMESTAMP NOT NULL)',
            $destinationTable,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            "INSERT INTO %s (`id`, `val`, `_timestamp`) VALUES
            ('1', 'a', '2026-01-01 00:00:00'),
            ('2', 'a', '2026-01-01 00:00:00'),
            ('3', 'a', '2026-01-01 00:00:00'),
            ('4', 'a', '2026-01-01 00:00:00')",
            $destinationTable,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'ALTER TABLE %s ADD COLUMN `new_col` STRING',
            $destinationTable,
        )));
        $this->bqClient->dataset($this->getDestinationDbName())->table($tableName)->update([
            'tableConstraints' => [
                'primaryKey' => ['columns' => 'id'],
            ],
        ]);

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` STRING, `val` STRING, `new_col` STRING)',
            $sourceTable,
        )));
        // an empty CSV value reaches the staging table as NULL, a quoted one as ''
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            "INSERT INTO %s (`id`, `val`, `new_col`) VALUES
            ('1', 'a', 'x'),
            ('2', 'b', 'x'),
            ('3', 'a', NULL),
            ('4', '', '')",
            $sourceTable,
        )));

        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            $tableName,
        ))->getTableDefinition();
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            $tableName,
        ))->getTableDefinition();

        (new IncrementalImporter(
            $this->bqClient,
            new DateTimeImmutable('2026-01-02 00:00:00', new DateTimeZone('UTC')),
        ))->importToTable(
            $source,
            $destination,
            new BigqueryImportOptions(
                isIncremental: true,
                useTimestamp: true,
                usingTypes: BigqueryImportOptions::USING_TYPES_STRING,
            ),
            new ImportState($destination->getTableName()),
        );

        $this->assertEqualsCanonicalizing(
            [
                // only the added column differs
                ['id' => '1', 'val' => 'a', '_timestamp' => '2026-01-02 00:00:00', 'new_col' => 'x'],
                ['id' => '2', 'val' => 'b', '_timestamp' => '2026-01-02 00:00:00', 'new_col' => 'x'],
                // NULL against an empty value is no change, so the row is not rewritten
                ['id' => '3', 'val' => 'a', '_timestamp' => '2026-01-01 00:00:00', 'new_col' => null],
                ['id' => '4', 'val' => '', '_timestamp' => '2026-01-02 00:00:00', 'new_col' => ''],
            ],
            $this->fetchTable($this->getDestinationDbName(), $tableName),
        );
    }

    /**
     * A workspace table typed by its input mapping is loaded from a string table through STRING staging,
     * so its typed columns are compared as text. A NULL in such a column must not hide an incoming value.
     */
    public function testIncrementalImportIntoTypedDestinationUpdatesNullValue(): void
    {
        $tableName = 'typed_destination_null_value';
        $destinationTable = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );
        $sourceTable = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` STRING NOT NULL, `amount` INT64, `_timestamp` TIMESTAMP NOT NULL)',
            $destinationTable,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            "INSERT INTO %s (`id`, `amount`, `_timestamp`) VALUES
            ('1', NULL, '2026-01-01 00:00:00'),
            ('2', NULL, '2026-01-01 00:00:00'),
            ('3', NULL, '2026-01-01 00:00:00'),
            ('4', 7, '2026-01-01 00:00:00')",
            $destinationTable,
        )));
        $this->bqClient->dataset($this->getDestinationDbName())->table($tableName)->update([
            'tableConstraints' => [
                'primaryKey' => ['columns' => 'id'],
            ],
        ]);

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` STRING, `amount` STRING)',
            $sourceTable,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            "INSERT INTO %s (`id`, `amount`) VALUES
            ('1', '5'),
            ('2', NULL),
            ('3', ''),
            ('4', '8')",
            $sourceTable,
        )));

        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            $tableName,
        ))->getTableDefinition();
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            $tableName,
        ))->getTableDefinition();

        (new IncrementalImporter(
            $this->bqClient,
            new DateTimeImmutable('2026-01-02 00:00:00', new DateTimeZone('UTC')),
        ))->importToTable(
            $source,
            $destination,
            new BigqueryImportOptions(
                isIncremental: true,
                useTimestamp: true,
                usingTypes: BigqueryImportOptions::USING_TYPES_STRING,
            ),
            new ImportState($destination->getTableName()),
        );

        $this->assertEqualsCanonicalizing(
            [
                ['id' => '1', 'amount' => 5, '_timestamp' => '2026-01-02 00:00:00'],
                // NULL against NULL or an empty value is no change, so the row is not rewritten
                ['id' => '2', 'amount' => null, '_timestamp' => '2026-01-01 00:00:00'],
                ['id' => '3', 'amount' => null, '_timestamp' => '2026-01-01 00:00:00'],
                ['id' => '4', 'amount' => 8, '_timestamp' => '2026-01-02 00:00:00'],
            ],
            $this->fetchTable($this->getDestinationDbName(), $tableName),
        );
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function nullPrimaryKeyProvider(): Generator
    {
        yield 'STRING primary key' => ['STRING'];
        yield 'INT64 primary key' => ['INT64'];
    }

    /**
     * A workspace input mapping may leave the primary key nullable and convert empty values to NULL,
     * so an empty key is stored as NULL. Loading the same empty key again must update that row,
     * not insert a duplicate.
     */
    #[DataProvider('nullPrimaryKeyProvider')]
    public function testIncrementalImportMatchesNullPrimaryKey(string $primaryKeyType): void
    {
        $tableName = 'null_primary_key';
        $destinationTable = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );
        $sourceTable = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` %s, `val` STRING)',
            $destinationTable,
            $primaryKeyType,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            "INSERT INTO %s (`id`, `val`) VALUES (NULL, 'a'), (CAST('1' AS %s), 'a')",
            $destinationTable,
            $primaryKeyType,
        )));
        $this->bqClient->dataset($this->getDestinationDbName())->table($tableName)->update([
            'tableConstraints' => [
                'primaryKey' => ['columns' => 'id'],
            ],
        ]);

        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` STRING, `val` STRING)',
            $sourceTable,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            "INSERT INTO %s (`id`, `val`) VALUES ('', 'b'), ('1', 'a')",
            $sourceTable,
        )));

        $destination = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            $tableName,
        ))->getTableDefinition();
        $source = (new BigqueryTableReflection(
            $this->bqClient,
            $this->getSourceDbName(),
            $tableName,
        ))->getTableDefinition();

        (new IncrementalImporter($this->bqClient))->importToTable(
            $source,
            $destination,
            new BigqueryImportOptions(
                convertEmptyValuesToNull: ['id'],
                isIncremental: true,
                usingTypes: BigqueryImportOptions::USING_TYPES_STRING,
            ),
            new ImportState($destination->getTableName()),
        );

        $this->assertEqualsCanonicalizing(
            [
                ['id' => null, 'val' => 'b'],
                ['id' => $primaryKeyType === 'INT64' ? 1 : '1', 'val' => 'a'],
            ],
            $this->fetchTable($this->getDestinationDbName(), $tableName),
        );
    }

    /**
     * @return Generator<string, array{BigqueryImportOptions::USING_TYPES_*}>
     */
    public static function partitionAwareImportProvider(): Generator
    {
        yield 'typed source' => [BigqueryImportOptions::USING_TYPES_USER];
        yield 'string source' => [BigqueryImportOptions::USING_TYPES_STRING];
    }

    /**
     * Partition-aware import only narrows which destination partitions the PK join reads; the rows
     * after the import must be the same with it off, on, and on but above the threshold.
     *
     * @param BigqueryImportOptions::USING_TYPES_* $usingTypes
     */
    #[DataProvider('partitionAwareImportProvider')]
    public function testPartitionAwareImportKeepsIncrementalImportResult(string $usingTypes): void
    {
        $sourceDayType = $usingTypes === BigqueryImportOptions::USING_TYPES_USER ? 'DATE' : 'STRING';
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s.`source` (`id` STRING, `day` %s, `value` STRING)',
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            $sourceDayType,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'INSERT INTO %1$s.`source` (`id`, `day`, `value`) VALUES '
            . "('a', CAST('2024-01-01' AS %2\$s), 'new'), "
            . "('b', CAST('2024-01-02' AS %2\$s), 'new'), "
            . "('c', CAST('2024-01-04' AS %2\$s), 'same id, new day'), "
            . "('d', CAST('2024-01-05' AS %2\$s), 'inserted')",
            BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()),
            $sourceDayType,
        )));
        $source = (new BigqueryTableReflection($this->bqClient, $this->getSourceDbName(), 'source'))
            ->getTableDefinition();
        assert($source instanceof BigqueryTableDefinition);

        $rowsByRun = [];
        $runs = [
            'off' => null,
            'on' => BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT,
            'above threshold' => 1,
        ];
        $decisionByRun = [];
        $timerNamesByRun = [];
        foreach ($runs as $run => $maxValues) {
            $tableName = 'partitioned_' . str_replace(' ', '_', $run);
            $destinationTable = sprintf(
                '%s.%s',
                BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
                BigqueryQuote::quoteSingleIdentifier($tableName),
            );
            $this->bqClient->runQuery($this->bqClient->query(sprintf(
                'CREATE TABLE %s (`id` STRING NOT NULL, `day` DATE NOT NULL, `value` STRING) PARTITION BY `day`',
                $destinationTable,
            )));
            $this->bqClient->runQuery($this->bqClient->query(sprintf(
                'INSERT INTO %s (`id`, `day`, `value`) VALUES'
                . " ('a', DATE '2024-01-01', 'old'), ('a', DATE '2024-01-02', 'old, other day'),"
                . " ('b', DATE '2024-01-02', 'old'), ('c', DATE '2024-01-03', 'old')",
                $destinationTable,
            )));
            $destination = (new BigqueryTableReflection($this->bqClient, $this->getDestinationDbName(), $tableName))
                ->getTableDefinition();
            assert($destination instanceof BigqueryTableDefinition);
            $destination = $this->cloneDefinitionWithDedupCol($destination, ['id', 'day']);

            $state = new ImportState($tableName);
            $result = (new IncrementalImporter($this->bqClient))->importToTable(
                $source,
                $destination,
                new BigqueryImportOptions(
                    isIncremental: true,
                    usingTypes: $usingTypes,
                    partitionAwareImport: $maxValues !== null,
                    partitionAwareImportMaxValues: $maxValues,
                ),
                $state,
            );
            $decisionByRun[$run] = $state->getPartitionAwareImportDecision()?->toLogContext();
            $timerNamesByRun[$run] = array_column($result->getTimers(), 'name');

            $rowsByRun[$run] = iterator_to_array($this->bqClient->runQuery($this->bqClient->query(sprintf(
                'SELECT `id`, CAST(`day` AS STRING) AS `day`, `value` FROM %s ORDER BY `id`, `day`',
                $destinationTable,
            ))), false);
        }

        $expected = [
            ['id' => 'a', 'day' => '2024-01-01', 'value' => 'new'],
            ['id' => 'a', 'day' => '2024-01-02', 'value' => 'old, other day'],
            ['id' => 'b', 'day' => '2024-01-02', 'value' => 'new'],
            ['id' => 'c', 'day' => '2024-01-03', 'value' => 'old'],
            ['id' => 'c', 'day' => '2024-01-04', 'value' => 'same id, new day'],
            ['id' => 'd', 'day' => '2024-01-05', 'value' => 'inserted'],
        ];
        self::assertSame($expected, $rowsByRun['off']);
        self::assertSame($expected, $rowsByRun['on']);
        self::assertSame($expected, $rowsByRun['above threshold']);

        // the source holds 4 distinct days; the threshold query stops at 1 + 1 values
        self::assertNull($decisionByRun['off']);
        self::assertSame(
            ['applied' => true, 'skippedReason' => null, 'column' => 'day', 'valueCount' => 4],
            $decisionByRun['on'],
        );
        self::assertSame(
            [
                'applied' => false,
                'skippedReason' => PartitionAwareImportDecision::SKIPPED_OVER_THRESHOLD,
                'column' => 'day',
                'valueCount' => 2,
            ],
            $decisionByRun['above threshold'],
        );
        self::assertNotContains('partitionAwareImportDistinctValues', $timerNamesByRun['off']);
        self::assertContains('partitionAwareImportDistinctValues', $timerNamesByRun['on']);
    }

    /**
     * @return Generator<string, array{string, string, string, string[]}>
     */
    public static function partitionedDestinationProvider(): Generator
    {
        // column type, PARTITION BY clause, value of row n (1..20) in partition d (0..59), filter values of d 10 and 11
        yield 'DATE, day' => [
            'DATE',
            'PARTITION BY `part`',
            'DATE_ADD(DATE \'2024-01-01\', INTERVAL d DAY)',
            ['2024-01-11', '2024-01-12'],
        ];
        yield 'TIMESTAMP, day: OR of half-open ranges' => [
            'TIMESTAMP',
            'PARTITION BY TIMESTAMP_TRUNC(`part`, DAY)',
            'TIMESTAMP_ADD(TIMESTAMP \'2024-01-01 00:00:00+00\', INTERVAL d * 24 + n HOUR)',
            ['2024-01-11', '2024-01-12'],
        ];
        yield 'INT64, integer range: bucket starts merged into one range' => [
            'INT64',
            'PARTITION BY RANGE_BUCKET(`part`, GENERATE_ARRAY(0, 600, 10))',
            'd * 10 + MOD(n, 10)',
            ['100', '110'],
        ];
    }

    /**
     * Guards that the rendered filter is one BigQuery can prune on (bare column, typed literals), which
     * SQL-text assertions cannot prove: a CAST(dest.col AS STRING) or IN (SELECT ...) filter reads every partition.
     *
     * @param string[] $expectedFilterValues
     */
    #[DataProvider('partitionedDestinationProvider')]
    public function testPartitionAwareImportFilterPrunesDestinationPartitions(
        string $columnType,
        string $partitionBy,
        string $valueExpression,
        array $expectedFilterValues,
    ): void {
        $this->createPartitionedDestination('partitioned_dest', $columnType, $partitionBy, $valueExpression);
        $this->createPartitionedSource($columnType, $valueExpression);

        $destinationReflection = new BigqueryTableReflection(
            $this->bqClient,
            $this->getDestinationDbName(),
            'partitioned_dest',
        );
        $destination = $destinationReflection->getTableDefinition();
        assert($destination instanceof BigqueryTableDefinition);
        $destination = $this->cloneDefinitionWithDedupCol($destination, ['id', 'part']);
        $source = (new BigqueryTableReflection($this->bqClient, $this->getSourceDbName(), 'source'))
            ->getTableDefinition();
        assert($source instanceof BigqueryTableDefinition);

        $sqlBuilder = new SqlBuilder();
        $column = PartitionAwareImportColumn::fromDestination(
            $destinationReflection->getPartitioningConfiguration(),
            $destination,
        );
        self::assertInstanceOf(PartitionAwareImportColumn::class, $column);
        $values = [];
        $result = $this->bqClient->runQuery($this->bqClient->query(
            $sqlBuilder->getSelectDistinctPartitionValuesCommand(
                $source,
                $column,
                BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT + 1,
            ),
        ));
        foreach ($result as $row) {
            assert(is_array($row));
            $value = $row[SqlBuilder::PARTITION_VALUE_ALIAS] ?? null;
            if (!is_string($value)) {
                self::fail('Distinct partition value query must return STRING values.');
            }
            $values[] = $value;
        }
        $filter = PartitionAwareImportFilter::fromDistinctValues(
            $column,
            $values,
            BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT,
        );
        self::assertNotNull($filter);
        self::assertSame($expectedFilterValues, $filter->values);

        $options = new BigqueryImportOptions(isIncremental: true, usingTypes: BigqueryImportOptions::USING_TYPES_USER);
        $timestamp = '2024-01-01 00:00:00';
        $statements = [
            'MERGE' => static fn(?PartitionAwareImportFilter $f) => $sqlBuilder->getMergeCommand(
                $source,
                $destination,
                $options,
                $timestamp,
                $f,
            ),
        ];
        foreach ($statements as $name => $buildSql) {
            $unfiltered = $this->getDryRunBytesProcessed($buildSql(null));
            $filtered = $this->getDryRunBytesProcessed($buildSql($filter));
            // pruned reads 2 of 60 equally sized partitions (~30x less) plus the small source; 10x leaves margin
            self::assertGreaterThan(0, $filtered, $name);
            self::assertLessThanOrEqual(
                intdiv($unfiltered, 10),
                $filtered,
                sprintf('%s: filtered %d bytes, unfiltered %d bytes', $name, $filtered, $unfiltered),
            );
        }
    }

    /**
     * SqlBuilder tests cannot catch the importer computing the filter but not passing it on, so this
     * compares the bytes BigQuery actually processed for the importer's own DML jobs with the option off and on.
     */
    public function testIncrementalImporterAppliesPartitionAwareFilter(): void
    {
        $expectedStatementTypes = ['MERGE'];
        $columnType = 'DATE';
        $partitionBy = 'PARTITION BY `part`';
        $valueExpression = 'DATE_ADD(DATE \'2024-01-01\', INTERVAL d DAY)';
        $this->createPartitionedSource($columnType, $valueExpression);
        $source = (new BigqueryTableReflection($this->bqClient, $this->getSourceDbName(), 'source'))
            ->getTableDefinition();
        assert($source instanceof BigqueryTableDefinition);
        // job listing has second precision and a shared project may skew clocks: filter by the unique table instead
        $minCreationTime = (int) (microtime(true) * 1000) - 60_000;
        $runId = substr(md5(uniqid('', true)), 0, 8);

        $bytesByRun = [];
        foreach (['off' => false, 'on' => true] as $run => $partitionAwareImport) {
            $tableName = sprintf('importer_%s_%s', $run, $runId);
            $this->createPartitionedDestination($tableName, $columnType, $partitionBy, $valueExpression);
            $destination = (new BigqueryTableReflection($this->bqClient, $this->getDestinationDbName(), $tableName))
                ->getTableDefinition();
            assert($destination instanceof BigqueryTableDefinition);

            (new IncrementalImporter($this->bqClient))->importToTable(
                $source,
                $this->cloneDefinitionWithDedupCol($destination, ['id', 'part']),
                new BigqueryImportOptions(
                    isIncremental: true,
                    usingTypes: BigqueryImportOptions::USING_TYPES_USER,
                    partitionAwareImport: $partitionAwareImport,
                    partitionAwareImportMaxValues: $partitionAwareImport
                        ? BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT
                        : null,
                ),
                new ImportState($tableName),
            );

            $bytesByRun[$run] = $this->getDmlBytesProcessedByStatementType(
                $minCreationTime,
                sprintf(
                    '%s.%s',
                    BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
                    BigqueryQuote::quoteSingleIdentifier($tableName),
                ),
            );
            self::assertSame($expectedStatementTypes, array_keys($bytesByRun[$run]), $run);
        }

        foreach ($expectedStatementTypes as $statementType) {
            // same data as the dry-run test: 2 of 60 partitions read, ~30x less; 10x leaves margin
            self::assertLessThanOrEqual(
                intdiv($bytesByRun['off'][$statementType], 10),
                $bytesByRun['on'][$statementType],
                sprintf(
                    '%s: on %d bytes, off %d bytes',
                    $statementType,
                    $bytesByRun['on'][$statementType],
                    $bytesByRun['off'][$statementType],
                ),
            );
        }
    }

    /**
     * @return Generator<string, array{BigqueryImportOptions::USING_TYPES_*, string, int}>
     */
    public static function integerRangePartitionAwareImportProvider(): Generator
    {
        // using types, source IDs (ARRAY<INT64>), destination partitions the source falls into
        yield 'over 4,000 consecutive IDs in 5 partitions' => [
            BigqueryImportOptions::USING_TYPES_USER,
            'GENERATE_ARRAY(505000, 509999)',
            5,
        ];
        yield 'over 4,000 consecutive IDs in 5 partitions, string source' => [
            BigqueryImportOptions::USING_TYPES_STRING,
            'GENERATE_ARRAY(505000, 509999)',
            5,
        ];
        yield 'new IDs and updates of old IDs in scattered partitions' => [
            BigqueryImportOptions::USING_TYPES_USER,
            'ARRAY_CONCAT([0, 500000], GENERATE_ARRAY(990000, 990099))',
            3,
        ];
        yield 'IDs below and above the range are in __UNPARTITIONED__' => [
            BigqueryImportOptions::USING_TYPES_USER,
            '[-5, 1000, 2000000]',
            2,
        ];
    }

    /**
     * Integer range counts partitions, not IDs: the filter applies to increments far over the threshold of IDs,
     * BigQuery reads only the source partitions (and __UNPARTITIONED__ for an out-of-range ID), and the rows
     * equal those of an import with the option off or over the threshold.
     *
     * @param BigqueryImportOptions::USING_TYPES_* $usingTypes
     */
    #[DataProvider('integerRangePartitionAwareImportProvider')]
    public function testPartitionAwareImportPrunesIntegerRangeDestination(
        string $usingTypes,
        string $sourceIds,
        int $expectedPartitionCount,
    ): void {
        $sourceTable = sprintf('%s.`source`', BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()));
        $sourceIdType = $usingTypes === BigqueryImportOptions::USING_TYPES_USER ? 'INT64' : 'STRING';
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` %s, `value` STRING)',
            $sourceTable,
            $sourceIdType,
        )));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'INSERT INTO %s (`id`, `value`) SELECT CAST(x AS %s), \'new\' FROM UNNEST(%s) AS x',
            $sourceTable,
            $sourceIdType,
            $sourceIds,
        )));
        $source = (new BigqueryTableReflection($this->bqClient, $this->getSourceDbName(), 'source'))
            ->getTableDefinition();
        assert($source instanceof BigqueryTableDefinition);
        $minCreationTime = (int) (microtime(true) * 1000) - 60_000;
        $runId = substr(md5(uniqid('', true)), 0, 8);

        $runs = [
            'off' => null,
            'on' => BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT,
            'over_threshold' => 1,
        ];
        $resultByRun = [];
        $bytesByRun = [];
        $decisionByRun = [];
        foreach ($runs as $run => $maxValues) {
            $tableName = sprintf('range_%s_%s', $run, $runId);
            $destinationTable = sprintf(
                '%s.%s',
                BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
                BigqueryQuote::quoteSingleIdentifier($tableName),
            );
            $this->bqClient->runQuery($this->bqClient->query(sprintf(
                'CREATE TABLE %s (`id` INT64 NOT NULL, `value` STRING)'
                . ' PARTITION BY RANGE_BUCKET(`id`, GENERATE_ARRAY(0, 1000000, 1000))',
                $destinationTable,
            )));
            // 1,000 partitions of 20 rows each, plus a row below and a row above the range
            $this->bqClient->runQuery($this->bqClient->query(sprintf(
                'INSERT INTO %s (`id`, `value`) SELECT b * 1000 + k * 50, REPEAT(\'x\', 1000)'
                . ' FROM UNNEST(GENERATE_ARRAY(0, 999)) AS b, UNNEST(GENERATE_ARRAY(0, 19)) AS k'
                . ' UNION ALL SELECT 2000000, \'old\' UNION ALL SELECT -5, \'old\'',
                $destinationTable,
            )));
            $destination = (new BigqueryTableReflection($this->bqClient, $this->getDestinationDbName(), $tableName))
                ->getTableDefinition();
            assert($destination instanceof BigqueryTableDefinition);
            $destination = $this->cloneDefinitionWithDedupCol($destination, ['id']);

            $state = new ImportState($tableName);
            $options = new BigqueryImportOptions(
                isIncremental: true,
                usingTypes: $usingTypes,
                partitionAwareImport: $maxValues !== null,
                partitionAwareImportMaxValues: $maxValues,
            );
            if ($run === 'on') {
                $this->assertIntegerRangeFilterPrunesInDryRun($source, $destination, $options);
            }
            (new IncrementalImporter($this->bqClient))->importToTable($source, $destination, $options, $state);
            $decisionByRun[$run] = $state->getPartitionAwareImportDecision()?->toLogContext();
            $bytesByRun[$run] = $this->getDmlBytesProcessedByStatementType($minCreationTime, $destinationTable);

            $resultByRun[$run] = iterator_to_array($this->bqClient->runQuery($this->bqClient->query(sprintf(
                'SELECT COUNT(*) AS `rows`, COUNT(DISTINCT `id`) AS `ids`,'
                . ' COUNTIF(`value` = \'new\') AS `new_rows`,'
                . ' FARM_FINGERPRINT(STRING_AGG(FORMAT(\'%%d:%%s\', `id`, `value`), \',\' ORDER BY `id`))'
                . ' AS `fingerprint`'
                . ' FROM %s',
                $destinationTable,
            ))), false);
        }

        $sourceRows = iterator_to_array($this->bqClient->runQuery($this->bqClient->query(sprintf(
            'SELECT COUNT(*) AS `source_rows` FROM %s',
            $sourceTable,
        ))), false);
        $sourceRowCount = is_array($sourceRows[0] ?? null) ? ($sourceRows[0]['source_rows'] ?? null) : null;
        self::assertIsInt($sourceRowCount);
        // every source ID exactly once with the new value, no duplicate from a missed partition
        $on = $resultByRun['on'][0] ?? null;
        self::assertIsArray($on);
        self::assertSame($on['rows'], $on['ids']);
        self::assertSame($sourceRowCount, $on['new_rows']);
        self::assertSame($resultByRun['off'], $resultByRun['on']);
        self::assertSame($resultByRun['off'], $resultByRun['over_threshold']);

        self::assertNull($decisionByRun['off']);
        self::assertSame(
            ['applied' => true, 'skippedReason' => null, 'column' => 'id', 'valueCount' => $expectedPartitionCount],
            $decisionByRun['on'],
        );
        self::assertSame(
            [
                'applied' => false,
                'skippedReason' => PartitionAwareImportDecision::SKIPPED_OVER_THRESHOLD,
                'column' => 'id',
                'valueCount' => 2,
            ],
            $decisionByRun['over_threshold'],
        );

        self::assertSame(['MERGE'], array_keys($bytesByRun['off']));
        self::assertSame(['MERGE'], array_keys($bytesByRun['on']));
        // the PR records these numbers as evidence
        fwrite(STDERR, sprintf(
            "\n[partition-aware integer range] %s: MERGE bytes off %d, on %d\n",
            $this->dataName(),
            $bytesByRun['off']['MERGE'],
            $bytesByRun['on']['MERGE'],
        ));
        // at most 5 of 1,001 partitions read; 10x leaves margin for the source and the fixed cost
        self::assertLessThanOrEqual(
            intdiv($bytesByRun['off']['MERGE'], 10),
            $bytesByRun['on']['MERGE'],
            sprintf('MERGE: on %d bytes, off %d bytes', $bytesByRun['on']['MERGE'], $bytesByRun['off']['MERGE']),
        );
    }

    private function assertIntegerRangeFilterPrunesInDryRun(
        BigqueryTableDefinition $source,
        BigqueryTableDefinition $destination,
        BigqueryImportOptions $options,
    ): void {
        $sqlBuilder = new SqlBuilder();
        $column = PartitionAwareImportColumn::fromDestination(
            (new BigqueryTableReflection(
                $this->bqClient,
                $destination->getSchemaName(),
                $destination->getTableName(),
            ))->getPartitioningConfiguration(),
            $destination,
        );
        self::assertInstanceOf(PartitionAwareImportColumn::class, $column);
        $values = [];
        foreach ($this->bqClient->runQuery($this->bqClient->query(
            $sqlBuilder->getSelectDistinctPartitionValuesCommand(
                $source,
                $column,
                BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT + 1,
            ),
        )) as $row) {
            assert(is_array($row) && is_string($row[SqlBuilder::PARTITION_VALUE_ALIAS]));
            $values[] = $row[SqlBuilder::PARTITION_VALUE_ALIAS];
        }
        $filter = PartitionAwareImportFilter::fromDistinctValues(
            $column,
            $values,
            BigqueryImportOptions::PARTITION_AWARE_IMPORT_MAX_VALUES_LIMIT,
        );
        self::assertNotNull($filter);

        $unfiltered = $this->getDryRunBytesProcessed(
            $sqlBuilder->getMergeCommand($source, $destination, $options, '2024-01-01 00:00:00'),
        );
        $filtered = $this->getDryRunBytesProcessed(
            $sqlBuilder->getMergeCommand($source, $destination, $options, '2024-01-01 00:00:00', $filter),
        );
        fwrite(STDERR, sprintf(
            "\n[partition-aware integer range] %s: dry-run MERGE bytes unfiltered %d, filtered %d\n",
            $this->dataName(),
            $unfiltered,
            $filtered,
        ));
        self::assertLessThanOrEqual(
            intdiv($unfiltered, 10),
            $filtered,
            sprintf('dry run: filtered %d bytes, unfiltered %d bytes', $filtered, $unfiltered),
        );
    }

    private function createPartitionedDestination(
        string $tableName,
        string $columnType,
        string $partitionBy,
        string $valueExpression,
    ): void {
        $table = sprintf(
            '%s.%s',
            BigqueryQuote::quoteSingleIdentifier($this->getDestinationDbName()),
            BigqueryQuote::quoteSingleIdentifier($tableName),
        );
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` STRING NOT NULL, `part` %s NOT NULL, `value` STRING) %s',
            $table,
            $columnType,
            $partitionBy,
        )));
        // 60 partitions with 20 rows each
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'INSERT INTO %s (`id`, `part`, `value`)'
            . ' SELECT CONCAT(\'row-\', CAST(d AS STRING), \'-\', CAST(n AS STRING)), %s, REPEAT(\'x\', 100)'
            . ' FROM UNNEST(GENERATE_ARRAY(0, 59)) AS d, UNNEST(GENERATE_ARRAY(1, 20)) AS n',
            $table,
            $valueExpression,
        )));
    }

    private function createPartitionedSource(string $columnType, string $valueExpression): void
    {
        $table = sprintf('%s.`source`', BigqueryQuote::quoteSingleIdentifier($this->getSourceDbName()));
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'CREATE TABLE %s (`id` STRING, `part` %s, `value` STRING)',
            $table,
            $columnType,
        )));
        // updates for rows of 2 of the 60 destination partitions
        $this->bqClient->runQuery($this->bqClient->query(sprintf(
            'INSERT INTO %s (`id`, `part`, `value`)'
            . ' SELECT CONCAT(\'row-\', CAST(d AS STRING), \'-\', CAST(n AS STRING)), %s, \'updated\''
            . ' FROM UNNEST([10, 11]) AS d, UNNEST(GENERATE_ARRAY(1, 3)) AS n',
            $table,
            $valueExpression,
        )));
    }

    /**
     * Bytes processed by this test's own finished UPDATE/DELETE/MERGE jobs whose SQL references $tableReference.
     * The importer runs each statement as a separate session query job, so no script child jobs are involved.
     *
     * @return array<string, int> statement type => bytes, sorted by statement type
     */
    private function getDmlBytesProcessedByStatementType(int $minCreationTime, string $tableReference): array
    {
        $bytes = [];
        $jobs = $this->bqClient->jobs([
            'minCreationTime' => $minCreationTime,
            'stateFilter' => 'done',
            'projection' => 'full',
        ]);
        foreach ($jobs as $job) {
            $query = self::arrayPath($job->info(), 'configuration', 'query', 'query');
            if (!is_string($query) || !str_contains($query, $tableReference)) {
                continue;
            }
            // jobs.list returns partial statistics; jobs.get has statementType and totalBytesProcessed
            $statistics = self::arrayPath($job->reload(), 'statistics', 'query');
            $statementType = is_array($statistics) ? ($statistics['statementType'] ?? null) : null;
            if (!in_array($statementType, ['UPDATE', 'DELETE', 'MERGE'], true)) {
                continue;
            }
            $processed = is_array($statistics) ? ($statistics['totalBytesProcessed'] ?? null) : null;
            if (!is_numeric($processed)) {
                self::fail(sprintf('Job %s has no totalBytesProcessed.', $job->id()));
            }
            $bytes[$statementType] = ($bytes[$statementType] ?? 0) + (int) $processed;
        }
        ksort($bytes);
        return $bytes;
    }

    /**
     * @param array<mixed> $data
     */
    private static function arrayPath(array $data, string ...$keys): mixed
    {
        $value = $data;
        foreach ($keys as $key) {
            if (!is_array($value) || !array_key_exists($key, $value)) {
                return null;
            }
            $value = $value[$key];
        }
        return $value;
    }

    private function getDryRunBytesProcessed(string $sql): int
    {
        // dry run only plans the statement: no data change, nothing billed
        $query = $this->bqClient->query($sql);
        $query->dryRun(true);
        $job = $this->bqClient->startQuery($query);
        $statistics = $job->info()['statistics'] ?? null;
        $bytes = is_array($statistics) ? ($statistics['totalBytesProcessed'] ?? null) : null;
        if (!is_numeric($bytes)) {
            self::fail('Dry run returned no totalBytesProcessed for: ' . $sql);
        }
        return (int) $bytes;
    }
}
