<?php

namespace Tabula17\Satelles\Traditio\Job;

enum ProcessJobOutput: string
{
    case FILE = 'file';
    case JSON = 'json';
    case NONE = 'none';
}
