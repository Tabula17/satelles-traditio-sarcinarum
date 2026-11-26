<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Job;


use ArrayAccess;
use Random\RandomException;
use Tabula17\Satelles\Utilis\Job\AbstractJob;

/**
 * Base para todos los jobs de procesamiento en swoole-file-transfer.
 * Extiende AbstractJob de satelles-utilis-proelio para coherencia con el ecosistema.
 *
 * Implementar getJobType() y validate() en cada job concreto:
 *
 *   class OdfConversionJob extends AbstractProcessJob {
 *       public function getJobType(): string { return 'odf.convert'; }
 *       public function validate(): void {
 *           if (empty($this->params['outputFormat'])) throw new \InvalidArgumentException('...');
 *       }
 *   }
 */
abstract class AbstractProcessJob extends AbstractJob
{
    public ProcessJobStatus $status = ProcessJobStatus::PENDING;
    public int $attempts = 0;
    // public int $maxAttempts = 3;
    //public int $priority = 0;

    /**
     * @param array|ArrayAccess $params
     * @param array $inputFiles
     * @param ProcessJobMode $mode
     * @param ProcessJobOutput $outputType
     * @param string|null $jobId
     * @param int $maxAttempts
     * @param int $priority
     * @param array $serverInputFiles Rutas relativas al directorio autorizado del servidor.
     */
    public function __construct(
        public readonly array|ArrayAccess $params = [],
        public readonly array             $inputFiles = [],  // rutas locales de archivos de entrada
        public readonly ProcessJobMode    $mode = ProcessJobMode::SYNC,
        public readonly ProcessJobOutput  $outputType = ProcessJobOutput::FILE,
        ?string                           $jobId = null,
        public readonly int               $maxAttempts = 3,
        public readonly int               $priority = 0,
        public readonly array             $serverInputFiles = [],
        public readonly ?string           $serverSubPath = null,
    )
    {
        $this->jobId = $jobId ?? 12
            |> random_bytes(...)
            |> bin2hex(...)
            |> (static fn($x) => sprintf('job_%s', $x));
        parent::__construct();
    }

    /** Identificador del tipo: 'odf.convert', 'report.generate', 'mail.send', etc. */
    abstract public function getJobType(): string;

    /** @throws \InvalidArgumentException */
    abstract public function validate(): void;

    public function markQueued(): void
    {
        $this->status = ProcessJobStatus::QUEUED;
    }

    public function markRunning(): void
    {
        $this->status = ProcessJobStatus::RUNNING;
    }

    public function markCompleted(): void
    {
        $this->status = ProcessJobStatus::COMPLETED;
    }

    public function markFailed(): void
    {
        $this->status = ProcessJobStatus::FAILED;
    }

    public function markRetrying(): void
    {
        $this->status = ProcessJobStatus::RETRYING;
        $this->attempts++;
    }

    public function cancel(): void
    {
        $this->status = ProcessJobStatus::CANCELLED;
    }

    public function canRetry(): bool
    {
        return $this->attempts < $this->maxAttempts && $this->status !== ProcessJobStatus::CANCELLED;
    }

    public function getStatus(): ProcessJobStatus
    {
        return $this->status;
    }

    public function isSync(): bool
    {
        return $this->mode === ProcessJobMode::SYNC;
    }

    public function hasInputFiles(): bool
    {
        return !empty($this->inputFiles);
    }

    public function expectsFileOutput(): bool
    {
        return $this->outputType === ProcessJobOutput::FILE;
    }

    public function isFireAndForget(): bool
    {
        return $this->outputType === ProcessJobOutput::NONE;
    }

    public function withPriority(int $priority): static
    {
        return clone($this, [
            "priority" => $priority
        ]);
    }

    public function withMaxAttempts(int $maxAttempts): static
    {
        return clone($this, [
            "maxAttempts" => $maxAttempts,
            "attempts" => 0
        ]);
    }

    public function toArray(): array
    {
        return [
            'job_id' => $this->jobId,
            'job_type' => $this->getJobType(),
            'params' => $this->params,
            'input_files' => array_map('basename', $this->inputFiles),
            'server_input_files' => $this->serverInputFiles,
            'mode' => $this->mode,
            'output_type' => $this->outputType,
            'priority' => $this->priority,
            'attempts' => $this->attempts,
            'status' => $this->status,
        ];
    }

}