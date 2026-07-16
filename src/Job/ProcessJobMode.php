<?php

namespace Tabula17\Satelles\Traditio\Job;

enum ProcessJobMode : string
{
    case SYNC = 'sync';
    case ASYNC = 'async';

}
