<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Server;

use Closure;
use LogicException;
use Tabula17\Satelles\Traditio\Exception\{ChecksumException, ProtocolException, TransferException};
use Tabula17\Satelles\Traditio\Job\{AbstractProcessJob,
    ProcessJobHandlerInterface,
    ProcessJobManager,
    ProcessJobMode,
    ProcessJobOutput,
    ProcessJobRegistry,
    ProcessJobResult,
    ProcessJobStatus};
use Tabula17\Satelles\Traditio\Protocol\{FrameBuffer, Packet, PacketEncoder, PacketType};
use Tabula17\Satelles\Traditio\Transfer\{ChunkEngine, ChecksumVerifier};
use RuntimeException;
use Swoole\Coroutine;
use Swoole\Server;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;
use Throwable;

final class FileTransferServer
{
    private Server $swoole;
    private PacketEncoder $encoder;
    private ChecksumVerifier $verifier;
    private ProcessJobManager $jobManager;

    /** @var array<int, FrameBuffer> */
    private array $buffers = [];

    /** @var array<int, array> estado de transferencias activas por fd */
    private array $transfers = [];

    /** @var array<string, int> jobId → fd para notificar resultado async */
    private array $jobFds = [];

    private ?Closure $doOnTransferComplete = null;
    private ?Closure $doOnJobComplete = null;

    public function __construct(
        private readonly TCPServerConfig $tcpServerConfig,
        private readonly string          $uploadDir = '/tmp/sft_uploads',
        private readonly string          $workDir = '/tmp/sft_work'
    )
    {
        $this->encoder = new PacketEncoder();
        $this->verifier = new ChecksumVerifier();
        $registry = new ProcessJobRegistry();
        $this->jobManager = new ProcessJobManager($registry);

        foreach ([$this->uploadDir, $this->workDir] as $dir) {
            if (!is_dir($dir) && !mkdir($dir, 0755, true) && !is_dir($dir)) {
                throw new RuntimeException(sprintf('Directory "%s" was not created', $dir));
            }
        }
    }

    // ── Configuración ─────────────────────────────────────────────────────

    public function registerJobHandler(ProcessJobHandlerInterface $handler): self
    {
        // Accedemos al registry a través del manager via reflexión no; mejor exponemos método
        // Solución limpia: guardamos handlers antes de construir el manager
        throw new LogicException('Usar useJobRegistry() antes de start()');
    }

    public function useJobRegistry(ProcessJobRegistry $registry): self
    {
        $this->jobManager = new ProcessJobManager($registry);
        $this->jobManager->setProgressSender(function (string $jobId, float $pct, ?string $msg) {
            $fd = $this->jobFds[$jobId] ?? null;
            if ($fd && $this->swoole->exist($fd)) {
                $this->swoole->send($fd, $this->encoder->encodeProcessProgress($jobId, $pct, $msg));
            }
        });
        return $this;
    }

    public function onTransferComplete(Closure $cb): self
    {
        $this->doOnTransferComplete = $cb;
        return $this;
    }

    public function onJobComplete(Closure $cb): self
    {
        $this->doOnJobComplete = $cb;
        return $this;
    }

    // ── Ciclo de vida ─────────────────────────────────────────────────────

    public function start(): void
    {
        try {
            $this->tcpServerConfig->validate();
        } catch (Throwable $e) {
            $this->tcpServerConfig->set('host', '0.0.0.0');
            $this->tcpServerConfig->set('port', 9501);
            echo "[Config] Configuración inválida, usando valores por defecto: {$e->getMessage()}\n";
        }
        $serverOptions = array_merge([
            'worker_num' => swoole_cpu_num(),
            'package_max_length' => 20 * 1024 * 1024,
        ], $this->tcpServerConfig->get('options') ?? []);

        $this->swoole = new Server(
            host: $this->tcpServerConfig->get('host'),
            port: $this->tcpServerConfig->get('port'),
            mode: $this->tcpServerConfig->get('mode') ?? SWOOLE_PROCESS,
            sock_type: $this->tcpServerConfig->get('type') ?? SWOOLE_SOCK_TCP
        );
        $this->swoole->set($serverOptions);

        $this->swoole->on('Connect', fn($s, $fd) => $this->buffers[$fd] = new FrameBuffer());
        $this->swoole->on('Receive', fn($s, $fd, $rid, $data) => $this->handleReceive($s, $fd, $data));
        $this->swoole->on('Close', fn($s, $fd) => $this->handleClose($fd));

        echo "[FileTransferServer] {$this->tcpServerConfig->get('host')}:{$this->tcpServerConfig->get('port')}\n";
        $this->swoole->start();
    }

    // ── Receive ───────────────────────────────────────────────────────────

    private function handleReceive(Server $server, int $fd, string $data): void
    {
        $buffer = $this->buffers[$fd] ??= new FrameBuffer();
        $buffer->feed($data);
        echo "[FileTransferServer] Receiving data\n";
        try {
            foreach ($buffer->drain() as $packet) {
                $this->dispatch($server, $fd, $packet);
            }
        } catch (ProtocolException $e) {
            echo "[Protocol] fd={$fd}: {$e->getMessage()}\n";
            $server->close($fd);
        } catch (Throwable $e) {
            echo "[Error] fd={$fd}: {$e->getMessage()}\n";
        }
    }

    private function handleClose(int $fd): void
    {
        unset($this->buffers[$fd], $this->transfers[$fd]);
    }

    // ── Dispatcher ────────────────────────────────────────────────────────

    private function dispatch(Server $server, int $fd, Packet $packet): void
    {
        echo "[FileTransferServer] fd={$fd} Packet: {$packet->typeName()}\n";
        match ($packet->type) {
            PacketType::UPLOAD_REQUEST => $this->handleUploadRequest($server, $fd, $packet),
            PacketType::DATA_CHUNK => $this->handleDataChunk($server, $fd, $packet),
            PacketType::UPLOAD_DONE => $this->handleUploadDone($server, $fd, $packet),
            PacketType::DOWNLOAD_REQUEST => $this->handleDownloadRequest($server, $fd, $packet),
            PacketType::PROCESS_REQUEST => $this->handleProcessRequest($server, $fd, $packet),
            PacketType::JOB_STATUS => $this->handleJobStatus($server, $fd, $packet),
            PacketType::JOB_FETCH => $this->handleJobFetch($server, $fd, $packet),
            PacketType::JOB_CANCEL => $this->handleJobCancel($server, $fd, $packet),
            PacketType::PING => $server->send($fd, $this->encoder->encodePong()),
            default => throw new ProtocolException("Paquete inesperado: {$packet->typeName()}"),
        };
    }

    // ── Upload ────────────────────────────────────────────────────────────

    private function handleUploadRequest(Server $server, int $fd, Packet $packet): void
    {
        $transferId = $this->uuid();
        $localPath = $this->uploadDir . '/' . preg_replace('/[^a-zA-Z0-9._\-]/', '_', basename($packet->require('filename')));
        echo "[FileTransferServer] Upload request for {$transferId} at {$localPath}, size={$packet->require('size')}, sha256={$packet->require('sha256')}\n";
        $this->transfers[$fd] = [
            'id' => $transferId,
            'path' => $localPath,
            'size' => (int)$packet->require('size'),
            'sha256' => $packet->require('sha256'),
            'chunk_size' => (int)$packet->require('chunk_size'),
            'received' => 0,
            'hash_ctx' => $this->verifier->newContext(),
            'type' => 'upload',
        ];

        $resumeFrom = 0;
        if ($packet->get('resume_offset') !== null && file_exists($localPath)) {
            $resumeFrom = min((int)$packet->get('resume_offset'), filesize($localPath));
            $this->transfers[$fd]['received'] = $resumeFrom;
        }

        $server->send($fd, $this->encoder->encodeUploadAccept($transferId, $resumeFrom));
    }

    private function handleDataChunk(Server $server, int $fd, Packet $packet): void
    {
        // Puede ser upload normal o parte de un process job
        $t = $this->transfers[$fd] ?? null;
        if (!$t) {
            return;
        }
        echo "[FileTransferServer] Receiving chunk for {$t['id']} at {$t['path']}, offset={$packet->require('offset')}, seq_no={$packet->require('seq_no')}\n";
        $offset = (int)$packet->require('offset');
        $data = $packet->require('data');
        $seqNo = (int)$packet->require('seq_no');

        $engine = new ChunkEngine($t['chunk_size']);
        $engine->writeChunk($t['path'], $offset, $data);
        $this->verifier->feedChunk($t['hash_ctx'], $data);

        $nextOffset = $offset + strlen($data);
        $this->transfers[$fd]['received'] = $nextOffset;

        $server->send($fd, $this->encoder->encodeChunkAck($t['id'], $seqNo, $nextOffset));
    }

    private function handleUploadDone(Server $server, int $fd, Packet $packet): void
    {
        $t = $this->transfers[$fd] ?? null;
        if (!$t) {
            echo "[FileTransferServer] Upload done for unknown transfer\n";
            return;
        }
        $type = $t['type'] ?? 'upload';
        echo "[FileTransferServer] Upload done for {$t['id']} ({$type}) at {$t['path']}, verifying...\n";
        if (!empty($t['sha256'])) {
            try {
                $this->verifier->verifyFile($t['path'], $t['sha256']);
            } catch (ChecksumException $e) {
                echo "[FileTransferServer] Upload failed for {$t['id']} ({$type}): {$e->getMessage()}\n";
                $server->send($fd, $this->encoder->encodeTransferError($t['id'], $e->getMessage()));
                return;
            }
        }
        echo "[FileTransferServer] Upload done for {$t['id']} ({$type}) at {$t['path']}, verified successfully\n";
        // Si es parte de un process job, iniciar el procesamiento
        if ($type === 'process') {
            echo "[FileTransferServer] Upload done for {$t['id']} ({$type}) at {$t['path']}, starting job processing...\n";
            $this->continueProcessJob($server, $fd, $t);
            return;
        }

        $server->send($fd, $this->encoder->encodeTransferOk($t['id'], $t['path']));
        if ($this->doOnTransferComplete) {
            ($this->doOnTransferComplete)($t);
        }
        unset($this->transfers[$fd]);
    }

    // ── Download ──────────────────────────────────────────────────────────

    private function handleDownloadRequest(Server $server, int $fd, Packet $packet): void
    {
        $filePath = $this->uploadDir . '/' . basename($packet->require('file_path'));
        if (!is_readable($filePath)) {
            $server->send($fd, $this->encoder->encodeTransferError('download', "Archivo no encontrado"));
            return;
        }

        $transferId = $this->uuid();
        $fileSize = filesize($filePath);
        $sha256 = $this->verifier->hashFile($filePath);
        $chunkSize = ChunkEngine::DEFAULT_CHUNK_SIZE;

        $server->send($fd, $this->encoder->encodeDownloadStart(
            $transferId, basename($filePath), $fileSize,
            mime_content_type($filePath) ?: 'application/octet-stream',
            $chunkSize, $sha256
        ));

        Coroutine::create(function () use ($server, $fd, $filePath, $transferId, $chunkSize) {
            $engine = new ChunkEngine($chunkSize);
            $total = 0;
            foreach ($engine->readChunks($filePath) as $chunk) {
                if (!$server->exist($fd)) return;
                $server->send($fd, $this->encoder->encodeDownloadChunk($transferId, $chunk['seq_no'], $chunk['offset'], $chunk['data']));
                $total++;
                Coroutine::sleep(0);
            }
            if ($server->exist($fd)) {
                $server->send($fd, $this->encoder->encodeDownloadDone($transferId, $total));
            }
        });
    }

    // ── Process Jobs ──────────────────────────────────────────────────────

    private function handleProcessRequest(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->require('job_id');
        $jobType = $packet->require('job_type');
        $params = (array)$packet->get('params', []);
        $inputFiles = (array)$packet->get('input_files', []);
        // FIX: leer metadatos de archivos (sha256 + size) enviados por el cliente
        $filesMeta = (array)$packet->get('input_files_meta', []);
        $mode = $packet->get('mode', ProcessJobMode::SYNC);
        $outputType = $packet->get('output_type', ProcessJobOutput::FILE);
        echo "[FileTransferServer] Processing job {$jobId} of type {$jobType} with params: " . json_encode($params) . "\n";
        echo "[FileTransferServer] Job {$jobId} all data: " . json_encode($packet->data) . "\n";
        // Si hay archivos de entrada, preparar recepción de chunks primero
        if (!empty($inputFiles)) {
            $stagingPath = $this->workDir . '/' . $jobId . '/_input';
            $this->transfers[$fd] = [
                'id' => $jobId,
                'path' => $stagingPath,
                'size' => (int)($filesMeta['size'] ?? 0),
                'sha256' => $filesMeta['sha256'] ?? '',
                'chunk_size' => ChunkEngine::DEFAULT_CHUNK_SIZE,
                'received' => 0,
                'hash_ctx' => $this->verifier->newContext(),
                'type' => 'process',
                'job_params' => $params,
                'job_type' => $jobType,
                'job_mode' => $mode,
                'output_type' => $outputType,
            ];
            echo "[FileTransferServer] Job {$jobId} requires input files, waiting for upload...\n";
            $server->send($fd, $this->encoder->encodeProcessAccept($jobId));
            return;
        }

        // Sin archivos: ejecutar directamente
        $this->jobFds[$jobId] = $fd;
        $this->runJob($server, $fd, $jobId, $jobType, $params, [], $mode, $outputType);
    }

    private function continueProcessJob(Server $server, int $fd, array $t): void
    {
        $this->runJob(
            $server, $fd,
            $t['id'], $t['job_type'], $t['job_params'],
            [$t['path']],
            $t['job_mode'], $t['output_type']
        );
        unset($this->transfers[$fd]);
    }

    private function runJob(Server $server, int $fd, string $jobId, string $jobType, array $params, array $inputFiles, string $mode, string $outputType): void
    {
        // Construimos un job genérico anónimo para pasar al manager
        $job = new class($params, $inputFiles, ProcessJobMode::tryFrom($mode), ProcessJobOutput::tryFrom($outputType), $jobId, $jobType) extends AbstractProcessJob {
            public function __construct(array $p, array $f, ProcessJobMode $m, ProcessJobOutput $o, string $id, private string $type)
            {
                parent::__construct($p, $f, $m, $o, $id);
            }

            public function getJobType(): string
            {
                return $this->type;
            }

            public function validate(): void
            {
            }
        };

        $this->jobFds[$jobId] = $fd;

        if ($mode === ProcessJobMode::ASYNC) {
            $server->send($fd, $this->encoder->encodeProcessQueued($jobId));
        } else {
            $server->send($fd, $this->encoder->encodeProcessProcessing($jobId));
        }

        $this->jobManager->dispatch($job, function (AbstractProcessJob $j, ProcessJobResult $result, ?Throwable $err) use ($server) {
            $fd = $this->jobFds[$j->jobId] ?? null;
            echo "[FileTransferServer] Job {$j->jobId} finished: " . ($result->success ? 'OK' : 'ERROR') . "\n";
            if ($this->doOnJobComplete) {
                ($this->doOnJobComplete)($j, $result);
            }
            echo "[FileTransferServer] Job {$j->jobId} result: " . var_export($result, true) . "\n";
            if (!$fd || !$server->exist($fd)) {
                // cliente desconectado, resultado queda guardado para JOB_FETCH
                echo "[FileTransferServer] Client fd={$fd} disconnected, result for job {$j->jobId} will be available for JOB_FETCH\n";
                return;
            }

            if (!$result->success) {
                $server->send($fd, $this->encoder->encodeProcessError($j->jobId, $result->errorMessage ?? 'Error'));
                unset($this->jobFds[$j->jobId]);
                return;
            }

            // Resultado JSON o void: enviar directo
            if ($result->isVoid() || $result->hasData()) {
                echo "[FileTransferServer] Job {$j->jobId} completed with result: " . json_encode($result->toArray()) . "\n";
                $server->send($fd, $this->encoder->encodeProcessResult($j->jobId, $result->toArray()));
                unset($this->jobFds[$j->jobId]);
                return;
            }

            // Resultado archivo: hacer download al cliente
            if ($result->hasFile()) {
                echo "[FileTransferServer] Job {$j->jobId} completed with file: {$result->outputFile}\n";
                $this->streamResultToClient($server, $fd, $j->jobId, $result->outputFile);
            }
        });
    }

    private function streamResultToClient(Server $server, int $fd, string $jobId, string $filePath): void
    {
        $transferId = $this->uuid();
        $fileSize = filesize($filePath);
        $sha256 = $this->verifier->hashFile($filePath);
        $chunkSize = ChunkEngine::DEFAULT_CHUNK_SIZE;
        echo "[FileTransferServer] Sending file for job {$jobId} to client\n";
        $server->send($fd, $this->encoder->encodeDownloadStart(
            $transferId, basename($filePath), $fileSize,
            mime_content_type($filePath) ?: 'application/octet-stream',
            $chunkSize, $sha256
        ));

        Coroutine::create(function () use ($server, $fd, $filePath, $transferId, $chunkSize, $jobId) {
            $engine = new ChunkEngine($chunkSize);
            $total = 0;
            foreach ($engine->readChunks($filePath) as $chunk) {
                echo "[FileTransferServer] Sending chunk for job {$jobId}\n";
                if (!$server->exist($fd)) {
                    return;
                }
                $server->send($fd, $this->encoder->encodeDownloadChunk($transferId, $chunk['seq_no'], $chunk['offset'], $chunk['data']));
                $total++;
                Coroutine::sleep(0.001);
            }
            if ($server->exist($fd)) {
                $server->send($fd, $this->encoder->encodeDownloadDone($transferId, $total));
            }
            unset($this->jobFds[$jobId]);
        });
    }

    // ── Jobs async ────────────────────────────────────────────────────────

    private function handleJobStatus(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->get('id');
        $status = $this->jobManager->getStatus($jobId);
        $server->send($fd, $this->encoder->encodeJobStatusResponse($jobId, $status));
    }

    private function handleJobFetch(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->get('id');
        $result = $this->jobManager->getResult($jobId);

        if (!$result) {
            $server->send($fd, $this->encoder->encodeProcessError($jobId, 'Resultado no encontrado'));
            return;
        }

        if ($result->hasFile()) {
            $this->jobFds[$jobId] = $fd;
            $this->streamResultToClient($server, $fd, $jobId, $result->outputFile);
        } else {
            $server->send($fd, $this->encoder->encodeProcessResult($jobId, $result->toArray()));
            $this->jobManager->cleanup($jobId);
        }
    }

    private function handleJobCancel(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->get('id');
        $success = $this->jobManager->cancel($jobId);
        $status = $success ? ProcessJobStatus::CANCELLED : ProcessJobStatus::NOT_FOUND;
        $server->send($fd, $this->encoder->encodeJobStatusResponse($jobId, $status));
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private function uuid(): string
    {
        return sprintf('%04x%04x-%04x-%04x-%04x-%04x%04x%04x',
            random_int(0, 0xffff), random_int(0, 0xffff), random_int(0, 0xffff),
            random_int(0, 0x0fff) | 0x4000, random_int(0, 0x3fff) | 0x8000,
            random_int(0, 0xffff), random_int(0, 0xffff), random_int(0, 0xffff)
        );
    }
}