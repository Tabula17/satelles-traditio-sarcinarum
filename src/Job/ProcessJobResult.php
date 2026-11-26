<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Job;

use Closure;
use Tabula17\Satelles\Traditio\Exception\JobException;
use Tabula17\Satelles\Utilis\Job\AbstractJobResult;

final class ProcessJobResult extends AbstractJobResult
{
    public ProcessJobOutput $outputType
        {
            set(ProcessJobOutput|string $value) {
                $this->outputType = is_string($value) ? ProcessJobOutput::from($value) : $value;
            }
        }

    public function __construct(
        string                  $jobId,
        public readonly bool    $success,
        ProcessJobOutput|string $outputType,
        public readonly ?string $outputFile = null,
        public readonly ?array  $outputData = null,
        public readonly ?string $errorMessage = null,
        public readonly float   $durationMs = 0.0,
        public readonly ?Closure $outputCallback = null,
    )
    {
        $this->jobId = $jobId;
        $this->outputType = $outputType;
        parent::__construct();
    }

    public static function success(string $jobId, string|ProcessJobOutput $outputType, ?string $outputFile = null, ?array $outputData = null, float $durationMs = 0.0, ?Closure $outputCallback = null): self
    {
        return new self(jobId: $jobId, success: true, outputType: $outputType, outputFile: $outputFile, outputData: $outputData, durationMs: $durationMs, outputCallback: $outputCallback);
    }

    public static function failure(string $jobId, string $message, float $durationMs = 0.0, ?Closure $outputCallback = null): self
    {
        return new self(jobId: $jobId, success: false, outputType: ProcessJobOutput::NONE, errorMessage: $message, durationMs: $durationMs, outputCallback: $outputCallback);
    }

    public function hasFile(): bool
    {
        return $this->outputFile !== null && file_exists($this->outputFile);
    }

    public function hasData(): bool
    {
        return $this->outputData !== null;
    }

    public function isVoid(): bool
    {
        return $this->outputType === ProcessJobOutput::NONE;
    }

    public function validate(): void
    {
        if (empty($this->jobId)) {
            throw new JobException('jobId no puede estar vacío');
        }
    }

    public function toArray(): array
    {
        return [
            'job_id' => $this->jobId,
            'success' => $this->success,
            'output_type' => $this->outputType,
            'output_file' => $this->outputFile,
            'output_data' => $this->outputData,
            'error_message' => $this->errorMessage,
            'duration_ms' => $this->durationMs,
        ];
    }

    public function jsonSerialize(): array
    {
        return $this->toArray();
    }
}