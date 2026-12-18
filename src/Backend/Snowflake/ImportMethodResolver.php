<?php

declare(strict_types=1);

namespace Keboola\Db\ImportExport\Backend\Snowflake;

/**
 * The only place that decides which Snowflake import method runs:
 * explicit request value > platform default (for AUTO).
 */
final class ImportMethodResolver
{
    public const PLATFORM_DEFAULT = ImportMethod::SINGLE_STATEMENT;

    public static function resolve(ImportMethod $requested): ResolvedImportMethod
    {
        if ($requested !== ImportMethod::AUTO) {
            return new ResolvedImportMethod($requested, ImportMethodSource::REQUEST);
        }

        return new ResolvedImportMethod(self::PLATFORM_DEFAULT, ImportMethodSource::DEFAULT);
    }
}
