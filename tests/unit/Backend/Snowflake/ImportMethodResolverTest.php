<?php

declare(strict_types=1);

namespace Tests\Keboola\Db\ImportExportUnit\Backend\Snowflake;

use Generator;
use InvalidArgumentException;
use Keboola\Db\ImportExport\Backend\Snowflake\ImportMethod;
use Keboola\Db\ImportExport\Backend\Snowflake\ImportMethodResolver;
use Keboola\Db\ImportExport\Backend\Snowflake\ImportMethodSource;
use Keboola\Db\ImportExport\Backend\Snowflake\ResolvedImportMethod;
use Keboola\Db\ImportExport\Backend\Snowflake\SnowflakeImportOptions;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Decision table of the Snowflake import method: an explicit value wins, AUTO falls back to the platform default.
 */
class ImportMethodResolverTest extends TestCase
{
    /**
     * @return Generator<string, array{ImportMethod, ImportMethod, ImportMethodSource}>
     */
    public static function decisionTable(): Generator
    {
        yield 'auto' => [ImportMethod::AUTO, ImportMethod::SINGLE_STATEMENT, ImportMethodSource::DEFAULT];
        yield 'explicit single statement' => [
            ImportMethod::SINGLE_STATEMENT,
            ImportMethod::SINGLE_STATEMENT,
            ImportMethodSource::REQUEST,
        ];
        yield 'explicit multi statement' => [
            ImportMethod::MULTI_STATEMENT,
            ImportMethod::MULTI_STATEMENT,
            ImportMethodSource::REQUEST,
        ];
    }

    #[DataProvider('decisionTable')]
    public function testResolve(
        ImportMethod $requested,
        ImportMethod $expectedMethod,
        ImportMethodSource $expectedSource,
    ): void {
        $resolved = ImportMethodResolver::resolve($requested);

        self::assertSame($expectedMethod, $resolved->method);
        self::assertSame($expectedSource, $resolved->source);
        self::assertSame($expectedMethod === ImportMethod::SINGLE_STATEMENT, $resolved->isSingleStatement());
    }

    /**
     * Callers of the split package that pass no resolved method get the platform default.
     */
    public function testOptionsWithoutResolvedMethodUsePlatformDefault(): void
    {
        $options = new SnowflakeImportOptions();

        self::assertSame(ImportMethod::SINGLE_STATEMENT, $options->getImportMethod()->method);
        self::assertSame(ImportMethodSource::DEFAULT, $options->getImportMethod()->source);
        self::assertTrue($options->useOptimizedImport());
    }

    public function testResolvedMethodRejectsAuto(): void
    {
        $this->expectException(InvalidArgumentException::class);
        new ResolvedImportMethod(ImportMethod::AUTO, ImportMethodSource::REQUEST);
    }
}
