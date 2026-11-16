<?php

namespace Tabula17\Satelles\Traditio\Job;

use Tabula17\Satelles\Utilis\Collection\TypedCollection;

class ProcessJobResultsCollection extends TypedCollection
{

    protected static function getType(): string
    {
        return ProcessJobResult::class;
    }
}