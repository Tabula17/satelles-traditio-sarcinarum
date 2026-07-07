<?php

namespace Tabula17\Satelles\Traditio\Transfer;

enum TransferStatus: string
{
    case ACTIVE = 'active';
    case PAUSED = 'paused';
    case COMPLETED = 'completed';
    case FAILED = 'failed';
}