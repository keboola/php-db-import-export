<?php

declare(strict_types=1);

namespace Keboola\Db\ImportExport\Backend\Snowflake;

/**
 * Where a resolved import method came from: the request or the platform default.
 */
enum ImportMethodSource: string
{
    case REQUEST = 'request';
    case DEFAULT = 'default';
}
