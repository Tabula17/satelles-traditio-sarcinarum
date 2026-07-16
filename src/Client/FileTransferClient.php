<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Client;


use Swoole\Coroutine\Client;
use Tabula17\Satelles\Traditio\Exception\TransferException;
use Tabula17\Satelles\Traditio\Job\{AbstractProcessJob, ProcessJobOutput, ProcessJobResult, ProcessJobStatus};
use Tabula17\Satelles\Traditio\Protocol\{FrameBuffer, Packet, PacketEncoder, PacketType};
use Tabula17\Satelles\Traditio\Transfer\{ChunkEngine, ChecksumVerifier};

final class FileTransferClient
{
    private Client $socket;
    private PacketEncoder $encoder;
    private ChecksumVerifier $verifier;
    private FrameBuffer $buffer;

    public function __construct(
        private readonly string $host,
        private readonly int    $port,
        private readonly float  $timeout = 30.0,
        private readonly int    $chunkSize = ChunkEngine::DEFAULT_CHUNK_SIZE,
        private readonly int    $maxRetries = 3,
    )
    {
        $this->encoder = new PacketEncoder();
        $this->verifier = new ChecksumVerifier();
        $this->buffer = new FrameBuffer();
    }

    public function connect(): void
    {
        $this->socket = new Client(SWOOLE_SOCK_TCP);
        $this->socket->set(['timeout' => $this->timeout]);
        if (!$this->socket->connect($this->host, $this->port)) {
            throw new TransferException("No se pudo conectar a {$this->host}:{$this->port}: {$this->socket->errMsg}");
        }
        echo "Conectado a {$this->host}:{$this->port}\n";
    }

    public function disconnect(): void
    {
        if (isset($this->socket)) $this->socket->close();
    }

    // ── Upload ────────────────────────────────────────────────────────────

    public function upload(string $localPath): array
    {
        if (!is_readable($localPath)) {
            throw new TransferException("Archivo no legible: {$localPath}");
        }

        $sha256 = $this->verifier->hashFile($localPath);
        $fileSize = filesize($localPath);
        $filename = basename($localPath);
        $mimeType = mime_content_type($localPath) ?: 'application/octet-stream';

        $this->send($this->encoder->encodeUploadRequest($filename, $fileSize, $mimeType, $this->chunkSize, $sha256));
        $accept = $this->receiveExpecting(PacketType::UPLOAD_ACCEPT);
        $transferId = $accept->require('transfer_id');
        $startFrom = (int)$accept->require('resume_from_offset');

        $this->sendChunks($localPath, $transferId, $startFrom);

        $engine = new ChunkEngine($this->chunkSize);
        $totalChunks = $engine->totalChunks($fileSize);
        $this->send($this->encoder->encodeUploadDone($transferId, $totalChunks));

        $result = $this->receiveExpecting(PacketType::TRANSFER_OK, PacketType::TRANSFER_ERROR);
        if ($result->type === PacketType::TRANSFER_ERROR) {
            throw new TransferException("Upload rechazado: " . $result->get('message'));
        }

        return ['transfer_id' => $transferId, 'saved_path' => $result->get('saved_path')];
    }

    // ── Download ──────────────────────────────────────────────────────────

    public function download(string $remoteFile, string $localDest): array
    {
        $this->send($this->encoder->encodeDownloadRequest($remoteFile));
        $start = $this->receiveExpecting(PacketType::DOWNLOAD_START, PacketType::TRANSFER_ERROR);

        if ($start->type === PacketType::TRANSFER_ERROR) {
            throw new TransferException("Download rechazado: " . $start->get('message'));
        }

        $sha256 = $start->require('sha256');
        $chunkSize = (int)$start->require('chunk_size');
        $engine = new ChunkEngine($chunkSize);

        while (true) {
            $pkt = $this->receiveExpecting(PacketType::DOWNLOAD_CHUNK, PacketType::DOWNLOAD_DONE, PacketType::TRANSFER_ERROR);
            if ($pkt->type === PacketType::TRANSFER_ERROR) throw new TransferException($pkt->get('message'));
            if ($pkt->type === PacketType::DOWNLOAD_DONE) break;
            $engine->writeChunk($localDest, (int)$pkt->require('offset'), $pkt->require('data'));
        }

        $this->verifier->verifyFile($localDest, $sha256);
        return ['path' => $localDest, 'sha256' => $sha256];
    }

    // ── Process Jobs ──────────────────────────────────────────────────────

    /**
     * Envía un job al servidor y espera el resultado (MODE_SYNC).
     * Si el job tiene archivos de entrada los sube primero.
     * Si el resultado es un archivo lo descarga a $outputPath.
     */
    public function submitJob(AbstractProcessJob $job, ?string $outputPath = null, ?callable $onProgress = null): ProcessJobResult
    {
        $job->validate();

        // FIX: calcular sha256 y size por cada archivo de entrada y enviarlos como metadatos
        $filesMeta = array_map(fn($f) => [
            'name' => basename($f),
            'sha256' => $this->verifier->hashFile($f),
            'size' => filesize($f),
        ], $job->inputFiles);
        echo "Enviando job {$job->getJobType()} (modo: {$job->mode})\n";
        // Enviar PROCESS_REQUEST
        $this->send($this->encoder->encodeProcessRequest(
            $job->jobId, $job->getJobType(), $job->params,
            array_map('basename', $job->inputFiles),
            $job->mode->value, $job->outputType->value, $filesMeta
        ));

        // Si hay archivos, esperar PROCESS_ACCEPT y subir chunks
        if ($job->hasInputFiles()) {
            echo "Subiendo archivos de entrada...\n";
            $accept = $this->receiveExpecting(PacketType::PROCESS_ACCEPT, PacketType::PROCESS_ERROR);
            echo "Subida de archivos de entrada aceptada {$accept->type->name}\n";
            if ($accept->type === PacketType::PROCESS_ERROR) {
                throw new TransferException("Job rechazado: " . $accept->get('message'));
            }
            echo "Archivos de entrada:\n" . implode("\n", $job->inputFiles) . "\n";
            foreach ($job->inputFiles as $filePath) {
                $this->sendChunks($filePath, $job->jobId, 0);
                $engine = new ChunkEngine($this->chunkSize);
                $this->send($this->encoder->encodeUploadDone($job->jobId, $engine->totalChunks(filesize($filePath))));
            }
        }

        // Modo async: servidor devuelve jobId para consultar después
        if (!$job->isSync()) {
            $queued = $this->receiveExpecting(PacketType::PROCESS_QUEUED, PacketType::PROCESS_ERROR);
            if ($queued->type === PacketType::PROCESS_ERROR) {
                throw new TransferException($queued->get('message'));
            }
            return ProcessJobResult::success($job->jobId, ProcessJobOutput::NONE);
        }

        // Modo sync: esperar resultado (con posibles PROCESS_PROGRESS intermedios)
        return $this->waitForResult($job->jobId, $outputPath, $onProgress);
    }

    /**
     * Consulta el estado de un job async.
     */
    public function jobStatus(string $jobId): string
    {
        $this->send($this->encoder->encodeJobStatus($jobId));
        return $this->receiveExpecting(PacketType::JOB_STATUS_RESPONSE)->require('status');
    }

    /**
     * Descarga el resultado de un job async completado.
     */
    public function fetchJobResult(string $jobId, ?string $outputPath = null, ?callable $onProgress = null): ProcessJobResult
    {
        $this->send($this->encoder->encodeJobFetch($jobId));
        return $this->waitForResult($jobId, $outputPath, $onProgress);
    }

    /**
     * Cancela un job async pendiente.
     */
    public function cancelJob(string $jobId): string
    {
        $this->send($this->encoder->encodeJobCancel($jobId));
        return $this->receiveExpecting(PacketType::JOB_STATUS_RESPONSE)->require('status');
    }

    // ── Control ───────────────────────────────────────────────────────────

    public function ping(): void
    {
        $this->send($this->encoder->encodePing());
        $this->receiveExpecting(PacketType::PONG);
    }

    // ── Internals ─────────────────────────────────────────────────────────

    private function waitForResult(string $jobId, ?string $outputPath, ?callable $onProgress): ProcessJobResult
    {
        echo "Esperando resultado de job {$jobId}...\n";
        while (true) {
            $pkt = $this->receiveExpecting(
                PacketType::PROCESS_PROCESSING,
                PacketType::PROCESS_PROGRESS,
                PacketType::PROCESS_RESULT,
                PacketType::PROCESS_ERROR,
                PacketType::DOWNLOAD_START,
                PacketType::TRANSFER_ERROR
            );
            echo "Recibido: {$pkt->type->name}\n";
            if ($pkt->type === PacketType::PROCESS_ERROR || $pkt->type === PacketType::TRANSFER_ERROR) {
                throw new TransferException("Job falló: " . $pkt->get('message'));
            }

            if ($pkt->type === PacketType::PROCESS_PROGRESS && $onProgress) {
                $onProgress((float)$pkt->get('pct', 0), $pkt->get('message'));
                continue;
            }

            if ($pkt->type === PacketType::PROCESS_PROCESSING) {
                continue;
            }

            if ($pkt->type === PacketType::PROCESS_RESULT) {
                $data = $pkt->data;
                unset($data['job_id']);
                return ProcessJobResult::success($jobId, $data['output_type'] ?? ProcessJobOutput::JSON, outputData: $data);
            }

            // DOWNLOAD_START: resultado es un archivo
            if ($pkt->type === PacketType::DOWNLOAD_START) {
                $destPath = $outputPath ?? (sys_get_temp_dir() . '/' . $jobId . '_result');
                $sha256 = $pkt->require('sha256');
                $chunkSize = (int)$pkt->require('chunk_size');
                $engine = new ChunkEngine($chunkSize);

                while (true) {
                    $cp = $this->receiveExpecting(PacketType::DOWNLOAD_CHUNK, PacketType::DOWNLOAD_DONE, PacketType::TRANSFER_ERROR);
                    if ($cp->type === PacketType::TRANSFER_ERROR) {
                        throw new TransferException($cp->get('message'));
                    }
                    if ($cp->type === PacketType::DOWNLOAD_DONE) {
                        break;
                    }
                    $engine->writeChunk($destPath, (int)$cp->require('offset'), $cp->require('data'));
                }

                $this->verifier->verifyFile($destPath, $sha256);
                return ProcessJobResult::success($jobId, ProcessJobOutput::FILE, outputFile: $destPath);
            }
        }
    }

    private function sendChunks(string $filePath, string $transferId, int $startOffset): void
    {
        $engine = new ChunkEngine($this->chunkSize);
        foreach ($engine->readChunks($filePath, $startOffset) as $chunk) {
            $attempt = 0;
            while ($attempt < $this->maxRetries) {
                $this->send($this->encoder->encodeDataChunk($transferId, $chunk['seq_no'], $chunk['offset'], $chunk['data']));
                $ack = $this->receiveExpecting(PacketType::CHUNK_ACK, PacketType::CHUNK_NACK);
                if ($ack->type === PacketType::CHUNK_ACK) {
                    break;
                }
                $attempt++;
            }
            if ($attempt === $this->maxRetries) {
                throw new TransferException("Chunk #{$chunk['seq_no']} rechazado {$this->maxRetries} veces");
            }
        }
    }

    private function send(string $frame): void
    {
        if ($this->socket->send($frame) === false) {
            throw new TransferException("Error al enviar: {$this->socket->errMsg}");
        }
        echo "Enviado: " . strlen($frame) . " bytes\n";
    }

    private function receiveExpecting(PacketType ...$expectedTypes): Packet
    {
        while (true) {
            foreach ($this->buffer->drain() as $packet) {
                if (in_array($packet->type, $expectedTypes, true)) {
                    return $packet;
                }
            }
            $data = $this->socket->recv($this->chunkSize + 256);
            if ($data === '' || $data === false) {
                throw new TransferException("Conexión cerrada inesperadamente");
            }
            $this->buffer->feed($data);
        }
    }
}