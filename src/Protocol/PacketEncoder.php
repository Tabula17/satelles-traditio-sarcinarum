<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Protocol;


use Tabula17\Satelles\Traditio\Exception\ProtocolException;
use Tabula17\Satelles\Traditio\Job\ProcessJobStatus;

final class PacketEncoder
{
    // ── Upload ────────────────────────────────────────────────────────────

    public function encodeUploadRequest(string $filename, int $fileSize, string $mimeType, int $chunkSize, string $sha256, ?int $resumeOffset = null): string
    {
        return $this->frame(PacketType::UPLOAD_REQUEST, json_encode([
            'filename' => $filename, 'size' => $fileSize, 'mime_type' => $mimeType,
            'chunk_size' => $chunkSize, 'sha256' => $sha256, 'resume_offset' => $resumeOffset,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeUploadAccept(string $transferId, int $resumeFrom = 0): string
    {
        return $this->frame(PacketType::UPLOAD_ACCEPT, json_encode([
            'transfer_id' => $transferId, 'resume_from_offset' => $resumeFrom,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeDataChunk(string $transferId, int $seqNo, int $offset, string $data): string
    {
        if (strlen($data) > FrameSizes::MAX_PAYLOAD->getBytes() - 52) {
            throw new ProtocolException('Chunk excede el tamaño máximo');
        }
        $payload = str_pad($transferId, 36, "\0")
            . pack('N', $seqNo)
            . pack('J', $offset)
            . $data
            . pack('N', crc32($data) & 0xFFFFFFFF);
        return $this->frame(PacketType::DATA_CHUNK, $payload);
    }

    public function encodeChunkAck(string $transferId, int $seqNo, int $nextOffset): string
    {
        return $this->frame(PacketType::CHUNK_ACK, json_encode([
            'transfer_id' => $transferId, 'seq_no' => $seqNo, 'next_offset' => $nextOffset,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeChunkNack(string $transferId, int $seqNo, string $reason): string
    {
        return $this->frame(PacketType::CHUNK_NACK, json_encode([
            'transfer_id' => $transferId, 'seq_no' => $seqNo, 'reason' => $reason,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeUploadDone(string $transferId, int $totalChunks): string
    {
        return $this->frame(PacketType::UPLOAD_DONE, json_encode([
            'transfer_id' => $transferId, 'total_chunks' => $totalChunks,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeTransferOk(string $transferId, string $savedPath): string
    {
        return $this->frame(PacketType::TRANSFER_OK, json_encode([
            'transfer_id' => $transferId, 'saved_path' => $savedPath,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeTransferError(string $transferId, string $message, int $code = 0): string
    {
        return $this->frame(PacketType::TRANSFER_ERROR, json_encode([
            'transfer_id' => $transferId, 'message' => $message, 'code' => $code,
        ], JSON_THROW_ON_ERROR));
    }

    // ── Download ──────────────────────────────────────────────────────────

    public function encodeDownloadRequest(string $filePath, ?int $resumeOffset = null, bool $deleteFile = false): string
    {
        return $this->frame(PacketType::DOWNLOAD_REQUEST, json_encode([
            'file_path' => $filePath, 'resume_offset' => $resumeOffset, 'delete_file' => $deleteFile
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeDownloadStart(string $transferId, string $filename, int $fileSize, string $mimeType, int $chunkSize, string $sha256, int $startOffset = 0): string
    {
        return $this->frame(PacketType::DOWNLOAD_START, json_encode([
            'transfer_id' => $transferId, 'filename' => $filename, 'size' => $fileSize,
            'mime_type' => $mimeType, 'chunk_size' => $chunkSize, 'sha256' => $sha256,
            'start_offset' => $startOffset,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeDownloadChunk(string $transferId, int $seqNo, int $offset, string $data): string
    {
        $payload = str_pad($transferId, 36, "\0")
            . pack('N', $seqNo)
            . pack('J', $offset)
            . $data
            . pack('N', crc32($data) & 0xFFFFFFFF);
        return $this->frame(PacketType::DOWNLOAD_CHUNK, $payload);
    }

    public function encodeDownloadDone(string $transferId, int $totalChunks): string
    {
        return $this->frame(PacketType::DOWNLOAD_DONE, json_encode([
            'transfer_id' => $transferId, 'total_chunks' => $totalChunks,
        ], JSON_THROW_ON_ERROR));
    }

    // ── Process ───────────────────────────────────────────────────────────

    public function encodeProcessRequest(string $jobId, string $jobType, array $params, array $inputFileNames, string $mode, string $outputType, array $filesMeta = [], array $serverInputFiles = [], ?string $serverSubPath = null): string
    {
        echo "Encoding process request for job {$jobId} of type {$jobType}\n";
        return $this->frame(PacketType::PROCESS_REQUEST, json_encode([
            'job_id' => $jobId, 'job_type' => $jobType, 'params' => $params,
            'input_files' => $inputFileNames,
            'input_files_meta' => $filesMeta,  // sha256+size por archivo
            'server_input_files' => $serverInputFiles,
            'server_sub_path_input_files' => $serverSubPath,
            'mode' => $mode, 'output_type' => $outputType,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeProcessAccept(string $jobId, int $resumeFrom = 0): string
    {
        return $this->frame(PacketType::PROCESS_ACCEPT, json_encode([
            'job_id' => $jobId, 'resume_from' => $resumeFrom,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeProcessProcessing(string $jobId, string $message = 'Processing'): string
    {
        return $this->frame(PacketType::PROCESS_PROCESSING, json_encode([
            'job_id' => $jobId, 'message' => $message,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeProcessProgress(string $jobId, float $pct, ?string $message = null): string
    {
        return $this->frame(PacketType::PROCESS_PROGRESS, json_encode([
            'job_id' => $jobId, 'pct' => round($pct, 1), 'message' => $message,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeProcessQueued(string $jobId, ?int $position = null): string
    {
        return $this->frame(PacketType::PROCESS_QUEUED, json_encode([
            'job_id' => $jobId, 'position' => $position,
        ], JSON_THROW_ON_ERROR));
    }

    public function encodeProcessResult(string $jobId, array $resultMeta): string
    {
        return $this->frame(PacketType::PROCESS_RESULT, json_encode(
            array_merge(['job_id' => $jobId], $resultMeta), JSON_THROW_ON_ERROR
        ));
    }

    public function encodeProcessError(string $jobId, string $message, int $code = 0): string
    {
        return $this->frame(PacketType::PROCESS_ERROR, json_encode([
            'job_id' => $jobId, 'message' => $message, 'code' => $code,
        ], JSON_THROW_ON_ERROR));
    }

    // ── Jobs async ────────────────────────────────────────────────────────

    public function encodeJobStatus(string $jobId): string
    {
        return $this->frame(PacketType::JOB_STATUS, $jobId);
    }

    public function encodeJobFetch(string $jobId): string
    {
        return $this->frame(PacketType::JOB_FETCH, $jobId);
    }

    public function encodeJobCancel(string $jobId): string
    {
        return $this->frame(PacketType::JOB_CANCEL, $jobId);
    }

    public function encodeJobStatusResponse(string $jobId, ProcessJobStatus $status, ?array $extra = null): string
    {
        return $this->frame(PacketType::JOB_STATUS_RESPONSE, json_encode([
            'job_id' => $jobId, 'status' => $status->value, 'extra' => $extra,
        ], JSON_THROW_ON_ERROR));
    }

    // ── Control ───────────────────────────────────────────────────────────

    public function encodePause(string $transferId): string
    {
        return $this->frame(PacketType::PAUSE, $transferId);
    }

    public function encodeResume(string $transferId): string
    {
        return $this->frame(PacketType::RESUME, $transferId);
    }

    public function encodePing(): string
    {
        return $this->frame(PacketType::PING, '');
    }

    public function encodePong(): string
    {
        return $this->frame(PacketType::PONG, '');
    }

    // ── Frame ─────────────────────────────────────────────────────────────

    private function frame(PacketType $type, string $payload): string
    {
        $total = FrameSizes::HEADER_SIZE->getBytes() + strlen($payload);
        if ($total > FrameSizes::MAX_PAYLOAD->getBytes() + FrameSizes::HEADER_SIZE->getBytes()) {
            throw new ProtocolException("Frame excede el tamaño máximo: {$total} bytes");
        }
        return pack('N', $total) . pack('C', $type->value) . $payload;
    }
}