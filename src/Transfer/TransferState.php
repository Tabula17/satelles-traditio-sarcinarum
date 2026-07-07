<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Transfer;

/**
 * Estado mutable de una transferencia individual.
 */
final class TransferState
{
    public TransferStatus $status         = TransferStatus::ACTIVE;
    public int            $bytesTransferred = 0;
    public int            $lastSeqNo      = -1;
    public int            $lastActivityAt;
    public ?int           $completedAt    = null;
    public ?string        $errorReason    = null;

    /** HashContext para SHA-256 incremental (no serializable) */
    public ?\HashContext   $hashContext    = null;

    public function __construct(
        public readonly string $transferId,
        public readonly string $filename,
        public readonly int    $fileSize,
        public readonly string $sha256Hash,
        public readonly int    $chunkSize,
        public readonly TransferAction $direction,   // 'upload' | 'download'
        public readonly string $localPath,
        public readonly int    $startedAt,
    ) {
        $this->lastActivityAt = $startedAt;
    }

    /**
     * Progreso de 0.0 a 1.0
     */
    public function progress(): float
    {
        if ($this->fileSize === 0) {
            return 1.0;
        }
        return min(1.0, $this->bytesTransferred / $this->fileSize);
    }

    /**
     * Velocidad de transferencia en bytes/segundo.
     */
    public function throughputBytesPerSecond(): float
    {
        $elapsed = max(1, time() - $this->startedAt);
        return $this->bytesTransferred / $elapsed;
    }

    /**
     * Offset desde donde reanudar (próximo byte esperado).
     */
    public function resumeOffset(): int
    {
        return $this->bytesTransferred;
    }

    public function toArray(): array
    {
        return [
            'transfer_id'      => $this->transferId,
            'filename'         => $this->filename,
            'file_size'        => $this->fileSize,
            'sha256_hash'      => $this->sha256Hash,
            'chunk_size'       => $this->chunkSize,
            'direction'        => $this->direction,
            'local_path'       => $this->localPath,
            'started_at'       => $this->startedAt,
            'status'           => $this->status->value,
            'bytes_transferred'=> $this->bytesTransferred,
            'last_seq_no'      => $this->lastSeqNo,
            'last_activity_at' => $this->lastActivityAt,
            'completed_at'     => $this->completedAt,
            'error_reason'     => $this->errorReason,
        ];
    }

    public static function fromArray(array $data): self
    {
        $state = new self(
            transferId: $data['transfer_id'],
            filename:   $data['filename'],
            fileSize:   $data['file_size'],
            sha256Hash: $data['sha256_hash'],
            chunkSize:  $data['chunk_size'],
            direction:  $data['direction'],
            localPath:  $data['local_path'],
            startedAt:  $data['started_at'],
        );

        $state->status            = TransferStatus::from($data['status']);
        $state->bytesTransferred  = $data['bytes_transferred'];
        $state->lastSeqNo         = $data['last_seq_no'];
        $state->lastActivityAt    = $data['last_activity_at'];
        $state->completedAt       = $data['completed_at'];
        $state->errorReason       = $data['error_reason'];

        return $state;
    }
}
