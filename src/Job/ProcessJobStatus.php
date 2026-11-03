<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Job;
enum ProcessJobStatus: string
{
    case PENDING = 'pending';
    case QUEUED = 'queued';
    case RUNNING = 'running';
    case COMPLETED = 'completed';
    case FAILED = 'failed';
    case RETRYING = 'retrying';
    case CANCELLED = 'cancelled';
    case NOT_FOUND = 'not_found';

    public function isFinished(): bool
    {
        return match ($this) {
            self::COMPLETED, self::FAILED, self::CANCELLED => true,
            default => false,
        };
    }

    public function isRunning(): bool
    {
        return match ($this) {
            self::PENDING, self::QUEUED, self::RUNNING, self::RETRYING => true,
            default => false,
        };
    }

    public function isPending(): bool
    {
        return match ($this) {
            self::PENDING, self::QUEUED => true,
            default => false,
        };
    }
    public function isAborted(): bool
    {
        return match ($this) {
            self::CANCELLED, self::FAILED => true,
            default => false,
        };
    }

}
