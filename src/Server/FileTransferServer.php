<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Server;

use Closure;
use InvalidArgumentException;
use JsonException;
use Tabula17\Satelles\Traditio\Exception\{ChecksumException, ProtocolException};
use Tabula17\Satelles\Traditio\Job\{AbstractProcessJob,
    ProcessJobManager,
    ProcessJobMode,
    ProcessJobOutput,
    ProcessJobRegistry,
    ProcessJobResult,
    ProcessJobStatus
};
use Tabula17\Satelles\Traditio\Protocol\{FrameBuffer, Packet, PacketEncoder, PacketType};
use Tabula17\Satelles\Traditio\Transfer\{ChunkEngine, ChecksumVerifier};
use Psr\Log\LoggerInterface;
use Random\RandomException;
use RuntimeException;
use Swoole\Coroutine;
use Swoole\Server;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;
use Throwable;

/**
 * Servidor TCP basado en Swoole para recepción de archivos, transferencias
 * y orquestación de trabajos de procesamiento (jobs).
 */
final class FileTransferServer
{
    private Server $swoole;
    private PacketEncoder $encoder;
    private ChecksumVerifier $verifier;
    private ProcessJobManager $jobManager;
    private readonly ServerTlsOptions $tls;

    /** @var array<int, FrameBuffer> Búferes de tramas de protocolo indexados por descriptor de archivo (fd). */
    private array $buffers = [];

    /** @var array<int, array{id: string, path: string, size: int, sha256: string, chunk_size: int, received: int, hash_ctx: mixed, type: string, job_params?: array, job_type?: string, job_mode?: string, output_type?: string}> Estado de transferencias activas por fd. */
    private array $transfers = [];

    /** @var array<string, int> Mapeo de jobId a descriptor de archivo (fd) para notificación de resultados. */
    private array $jobFds = [];

    /** @var array<string, array<string>> Archivos de entrada por job; nunca se borran como resultado. */
    private array $jobInputs = [];

    /** @var (Closure(array): void)|null Callback ejecutado al completar una transferencia de archivo. */
    private ?Closure $doOnTransferComplete = null;

    /** @var (Closure(AbstractProcessJob, ProcessJobResult): void)|null Callback ejecutado al finalizar la ejecución de un job. */
    private ?Closure $doOnJobComplete = null;
    private ?Closure $doOnJobFinished = null;

    private array $onServerStart = [];
    private array $onServerStop = [];
    private array $onBeforeServerStop = [];

    /**
     * @param TCPServerConfig $tcpServerConfig Configuración del servidor TCP (host, puerto, modo, opciones).
     * @param string $uploadDir Directorio de almacenamiento para archivos subidos.
     * @param string $workDir Directorio temporal de trabajo para la ejecución de jobs.
     * @param LoggerInterface|null $logger Logger PSR-3 opcional para trazabilidad y depuración.
     * @param string|null $serverInputDir Directorio autorizado para archivos existentes; null deshabilita esta opción.
     * @throws InvalidArgumentException Si mTLS está configurado sin ruta al CA.
     * @throws RuntimeException Si no se pueden crear los directorios de subida o trabajo.
     */
    public function __construct(
        private readonly TCPServerConfig  $tcpServerConfig,
        private readonly string           $uploadDir = '/tmp/sft_uploads',
        private readonly string           $workDir = '/tmp/sft_work',
        private readonly ?LoggerInterface $logger = null,
        private readonly ?string          $serverInputDir = null
    )
    {
        $this->encoder = new PacketEncoder();
        $this->verifier = new ChecksumVerifier();
        $this->tls = ServerTlsOptions::fromConfig($tcpServerConfig);
        $registry = new ProcessJobRegistry();
        $this->jobManager = new ProcessJobManager($registry);

        foreach ([$this->uploadDir, $this->workDir] as $dir) {
            if (!is_dir($dir) && !mkdir($dir, 0755, true) && !is_dir($dir)) {
                throw new RuntimeException(sprintf('Directory "%s" was not created', $dir));
            }
        }
    }

    // ── Configuración ─────────────────────────────────────────────────────

    /**
     * Configura el registro de manejadores de trabajos (jobs) a utilizar en el servidor.
     *
     * @param ProcessJobRegistry $registry Registro con los handlers de jobs registrados.
     * @return self
     */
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

    public function addOnStart(Closure $cb): self
    {
        if (!in_array($cb, $this->onServerStart, true)) {
            $this->onServerStart[] = $cb;
        }
        return $this;
    }

    public function addOnBeforeStop(Closure $cb): self
    {
        if (!in_array($cb, $this->onBeforeServerStop, true)) {
            $this->onBeforeServerStop[] = $cb;
        }
        return $this;
    }

    public function addOnStop(Closure $cb): self
    {
        if (!in_array($cb, $this->onServerStop, true)) {
            $this->onServerStop[] = $cb;
        }
        return $this;
    }

    /**
     * Registra un callback a ejecutar cuando una transferencia de archivo finaliza exitosamente.
     *
     * @param Closure(array): void $cb Función que recibe los metadatos de la transferencia.
     * @return self
     */
    public function onTransferComplete(Closure $cb): self
    {
        $this->doOnTransferComplete = $cb;
        return $this;
    }

    /**
     * Registra un callback a ejecutar cuando un trabajo de procesamiento finaliza.
     *
     * @param Closure(AbstractProcessJob, ProcessJobResult): void $cb Función que recibe el job y su resultado.
     * @return self
     */
    public function onJobComplete(Closure $cb): self
    {
        $this->doOnJobComplete = $cb;
        return $this;
    }

    public function onJobFinished(Closure $cb): self
    {
        $this->doOnJobFinished = $cb;
        return $this;
    }


    /**
     * @param string $host
     * @param int $port
     * @param int $sockType
     * @return self
     */
    public function listen(string $host, int $port, int $sockType): self
    {
        $sockType |= $this->tls->socketFlagsFor($sockType);
        if (isset($this->swoole)) {
            $this->swoole->addlistener($host, $port, $sockType);
        } else {
            $this->listeners[] = [$host, $port, $sockType];
        }
        return $this;

    }

    private array $listeners = [];
    // ── Ciclo de vida ─────────────────────────────────────────────────────

    /**
     * Inicia el servidor TCP de Swoole y comienza a escuchar conexiones entrantes.
     */
    public function start(): void
    {
        try {
            $this->tcpServerConfig->validate();
        } catch (Throwable $e) {
            $this->tcpServerConfig->set('host', '0.0.0.0');
            $this->tcpServerConfig->set('port', 9501);
            $this->logger?->error("Configuración inválida, usando valores por defecto: {$e->getMessage()}");
        }
        $serverOptions = array_merge([
            'worker_num' => swoole_cpu_num(),
            'package_max_length' => 20 * 1024 * 1024,
        ], $this->tls->options);

        $sockType = (int)($this->tcpServerConfig->get('type') ?? SWOOLE_SOCK_TCP);
        $sockType |= $this->tls->socketFlagsFor($sockType);

        $this->swoole = new Server(
            host: $this->tcpServerConfig->get('host'),
            port: $this->tcpServerConfig->get('port'),
            mode: $this->tcpServerConfig->get('mode') ?? SWOOLE_PROCESS,
            sock_type: $sockType
        );
        while (!empty($this->listeners)) {
            $listener = array_shift($this->listeners);
            $this->swoole->addlistener($listener[0], $listener[1], $listener[2]);
        }
        $this->swoole->set($serverOptions);

        $this->swoole->on('Connect', fn($s, $fd) => $this->buffers[$fd] = new FrameBuffer());
        $this->swoole->on('Receive', fn($s, $fd, $rid, $data) => $this->handleReceive($s, $fd, $data));
        $this->swoole->on('Close', fn($s, $fd) => $this->handleClose($fd));
        $tlsInfo = $this->tls->enabled
            ? sprintf(' TLS/mTLS (verify_peer=%s)', !empty($this->tls->options['ssl_verify_peer']) ? 'on' : 'off')
            : ' sin TLS';
        $this->logger?->info("Iniciando servidor de transferencia de archivos: {$this->tcpServerConfig->get('host')}:{$this->tcpServerConfig->get('port')}{$tlsInfo}");
        $this->swoole->on('Start', fn($s) => $this->handleOnStart());
        $this->swoole->on('BeforeShutdown', fn($s) => $this->handleOnBeforeStop());
        $this->swoole->on('Shutdown', fn($s) => $this->handleOnStop());
        $this->swoole->start();
    }

    private function handleOnStart(): void
    {
        foreach ($this->onServerStart as $cb) {
            $cb($this->swoole);
        }
    }

    private function handleOnBeforeStop(): void
    {
        foreach ($this->onBeforeServerStop as $cb) {
            $cb($this->swoole);
        }
    }

    private function handleOnStop(): void
    {
        foreach ($this->onServerStop as $cb) {
            $cb($this->swoole);
        }
    }
    // ── Receive ───────────────────────────────────────────────────────────

    /**
     * Maneja la recepción de datos crudos desde un cliente y despacha los paquetes extraídos.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo de la conexión del cliente.
     * @param string $data Datos binarios/texto recibidos.
     */
    private function handleReceive(Server $server, int $fd, string $data): void
    {
        $buffer = $this->buffers[$fd] ??= new FrameBuffer();
        $buffer->feed($data);
        $this->logger?->debug("Receiving data from fd={$fd}");
        try {
            foreach ($buffer->drain() as $packet) {
                $this->dispatch($server, $fd, $packet);
            }
        } catch (ProtocolException $e) {
            $this->logger?->error("Protocol error on fd={$fd}: {$e->getMessage()}");
            $server->close($fd);
        } catch (Throwable $e) {
            $this->logger?->error("Unexpected error on fd={$fd}: {$e->getMessage()}");
        }
    }

    /**
     * Limpia recursos y estados asociados cuando un cliente cierra la conexión.
     *
     * @param int $fd Descriptor de archivo de la conexión cerrada.
     */
    private function handleClose(int $fd): void
    {
        unset($this->buffers[$fd], $this->transfers[$fd]);
    }

    // ── Dispatcher ────────────────────────────────────────────────────────

    /**
     * Despacha el paquete recibido al manejador correspondiente según su tipo.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente emisor.
     * @param Packet $packet Paquete de protocolo deserializado.
     * @throws ProtocolException Si el tipo de paquete recibido no es soportado o esperado.
     * @throws RandomException Si ocurre un error al generar identificadores únicos.
     * @throws JsonException Si ocurre un error de codificación/decodificación JSON.
     */
    private function dispatch(Server $server, int $fd, Packet $packet): void
    {
        $this->logger?->debug("Dispatching packet for fd={$fd}: {$packet->typeName()}");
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

    /**
     * Procesa una solicitud de subida de archivo preparando el contexto y respondiendo con UPLOAD_ACCEPT.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete con los metadatos de subida (nombre, tamaño, sha256, chunk_size).
     * @throws RandomException Si falla la generación del UUID de transferencia.
     * @throws JsonException Si falla la codificación de la respuesta.
     */
    private function handleUploadRequest(Server $server, int $fd, Packet $packet): void
    {
        $transferId = $this->uuid();
        $localPath = $this->uploadDir . '/' . preg_replace('/[^a-zA-Z0-9._\-]/', '_', basename($packet->require('filename')));
        $this->logger?->info("Upload request for {$transferId} at {$localPath}, size={$packet->require('size')}, sha256={$packet->require('sha256')}");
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

    /**
     * Escribe un chunk recibido en el archivo destino y envía confirmación CHUNK_ACK.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete con los datos del chunk (offset, seq_no, data).
     * @throws JsonException Si falla la codificación del paquete ACK.
     */
    private function handleDataChunk(Server $server, int $fd, Packet $packet): void
    {
        // Puede ser upload normal o parte de un process job
        $t = $this->transfers[$fd] ?? null;
        if (!$t) {
            return;
        }
        $this->logger?->debug("Receiving chunk for {$t['id']} at {$t['path']}, offset={$packet->require('offset')}, seq_no={$packet->require('seq_no')}");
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

    /**
     * Finaliza la subida de un archivo, verifica su integridad SHA-256 e inicia el trabajo si corresponde.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete UPLOAD_DONE.
     * @throws JsonException Si falla la codificación de la respuesta.
     */
    private function handleUploadDone(Server $server, int $fd, Packet $packet): void
    {
        $t = $this->transfers[$fd] ?? null;
        if (!$t) {
            $this->logger?->error("Upload done for unknown transfer");
            return;
        }

        $type = $t['type'] ?? 'upload';
        $this->logger?->info("Upload done for {$t['id']} ({$type}) at {$t['path']}, verifying...");

        if (!empty($t['sha256'])) {
            try {
                $this->verifier->verifyFile($t['path'], $t['sha256']);
            } catch (ChecksumException $e) {
                $this->logger?->error("Upload failed for {$t['id']} ({$type}): {$e->getMessage()}");
                $server->send($fd, $this->encoder->encodeTransferError($t['id'], $e->getMessage()));
                unset($this->transfers[$fd]);
                return;
            }
        }

        $this->logger?->info("Upload done for {$t['id']} ({$type}) at {$t['path']}, verified successfully");

        // Manejo de jobs con archivos
        if ($type === 'process') {
            $this->transfers[$fd]['completed_files'][] = $t['path'];
            $nextIndex = $t['current_file_index'] + 1;
            $totalFiles = count($t['files_queue']);

            // Si quedan más archivos por recibir del cliente
            if ($nextIndex < $totalFiles) {
                $nextFile = $t['files_queue'][$nextIndex];
                $this->transfers[$fd]['current_file_index'] = $nextIndex;
                $this->transfers[$fd]['path'] = $nextFile['path'];
                $this->transfers[$fd]['size'] = $nextFile['size'];
                $this->transfers[$fd]['sha256'] = $nextFile['sha256'];
                $this->transfers[$fd]['received'] = 0;
                $this->transfers[$fd]['hash_ctx'] = $this->verifier->newContext();

                $this->logger?->info("File {$nextIndex}/{$totalFiles} uploaded for job {$t['id']}. Waiting for next file: {$nextFile['name']}");
                return;
            }

            // Todos los archivos han sido recibidos
            $this->logger?->info("All {$totalFiles} files uploaded for job {$t['id']}, starting job processing...");
            $allFiles = $this->transfers[$fd]['completed_files'];
            $this->continueProcessJob($server, $fd, $this->transfers[$fd], $allFiles);
            return;
        }

        // Subida estándar de un archivo
        $server->send($fd, $this->encoder->encodeTransferOk($t['id'], $t['path']));
        if ($this->doOnTransferComplete) {
            try {
                ($this->doOnTransferComplete)($t);
            } catch (Throwable $e) {
                $this->logger?->error("Error executing onTransferComplete callback for transfer {$t['id']}: {$e->getMessage()}");
                $server->send($fd, $this->encoder->encodeTransferError($t['id'], $e->getMessage()));
                $server->close($fd);
            }
        }
        unset($this->transfers[$fd]);
    }

    // ── Download ──────────────────────────────────────────────────────────

    /**
     * Procesa una solicitud de descarga de archivo iniciando el streaming en chunks via corrutina.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete con la ruta del archivo solicitado.
     * @throws JsonException
     * @throws RandomException
     */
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
        $deleteFile = $packet->get('delete_file', false);

        $filePath
            |> basename(...)
            |> (fn($x) => $this->encoder->encodeDownloadStart($transferId, $x, $fileSize, mime_content_type($filePath) ?: 'application/octet-stream', $chunkSize, $sha256))
            |> (static fn($x) => $server->send($fd, $x));

        Coroutine::create(function () use ($deleteFile, $server, $fd, $filePath, $transferId, $chunkSize) {
            $engine = new ChunkEngine($chunkSize);
            $total = 0;
            foreach ($engine->readChunks($filePath) as $chunk) {
                if (!$server->exist($fd)) {
                    return;
                }
                $server->send($fd, $this->encoder->encodeDownloadChunk($transferId, $chunk['seq_no'], $chunk['offset'], $chunk['data']));
                $total++;
                Coroutine::sleep(0);
            }
            if ($server->exist($fd)) {
                $server->send($fd, $this->encoder->encodeDownloadDone($transferId, $total));
                if ($deleteFile) {
                    unlink($filePath);
                }
            }
        });
    }

    // ── Process Jobs ──────────────────────────────────────────────────────

    /**
     * Procesa una solicitud de ejecución de trabajo (PROCESS_REQUEST).
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete con los datos del job (job_id, job_type, params, input_files, mode, output_type).
     * @throws JsonException Si falla la codificación de respuestas de protocolo.
     */
    private function handleProcessRequest(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->require('job_id');
        $jobType = $packet->require('job_type');
        $params = (array)$packet->get('params', []);
        $inputFiles = (array)$packet->get('input_files', []);
        $filesMeta = (array)$packet->get('input_files_meta', []);
        $serverSubPath = $packet->get('server_sub_path_input_files');
        $mode = $packet->get('mode', ProcessJobMode::SYNC->value);
        $outputType = $packet->get('output_type', ProcessJobOutput::FILE->value);

        try {
            $serverInputFiles = $packet->get('server_input_files', []);
            if (!is_array($serverInputFiles) || !array_is_list($serverInputFiles)) {
                throw new InvalidArgumentException('Lista de archivos del servidor inválida');
            }
            $serverInputFiles = $this->resolveServerInputFiles($serverInputFiles, $serverSubPath);
        } catch (InvalidArgumentException $e) {
            $server->send($fd, $this->encoder->encodeProcessError($jobId, $e->getMessage()));
            return;
        }

        $this->logger?->info("Processing job {$jobId} of type {$jobType} with params: " . json_encode($params));
        $this->logger?->debug("Job {$jobId} all data: " . json_encode($packet->data));

        // Si hay archivos de entrada, preparar recepción secuencial de los mismos
        if (!empty($inputFiles)) {
            $jobDir = $this->workDir . '/' . $jobId;
            if (!is_dir($jobDir) && !mkdir($jobDir, 0755, true) && !is_dir($jobDir)) {
                $server->send($fd, $this->encoder->encodeProcessError($jobId, "No se pudo crear el directorio de trabajo: {$jobDir}"));
                return;
            }

            // Construir la cola de archivos a recibir
            $filesQueue = [];
            foreach ($inputFiles as $idx => $fileName) {
                $safeName = preg_replace('/[^a-zA-Z0-9._\-]/', '_', basename($fileName));
                $meta = $filesMeta[$idx] ?? [];
                $filesQueue[] = [
                    'name' => $safeName,
                    'path' => $jobDir . '/' . $safeName,
                    'size' => (int)($meta['size'] ?? 0),
                    'sha256' => $meta['sha256'] ?? '',
                ];
            }

            $firstFile = $filesQueue[0];

            $this->transfers[$fd] = [
                'id' => $jobId,
                'type' => 'process',
                'job_params' => $params,
                'job_type' => $jobType,
                'job_mode' => $mode,
                'output_type' => $outputType,
                'chunk_size' => ChunkEngine::DEFAULT_CHUNK_SIZE,
                'files_queue' => $filesQueue,
                'current_file_index' => 0,
                'completed_files' => $serverInputFiles,
                // Estado del archivo actual en curso
                'path' => $firstFile['path'],
                'size' => $firstFile['size'],
                'sha256' => $firstFile['sha256'],
                'received' => 0,
                'hash_ctx' => $this->verifier->newContext(),
            ];

            $this->logger?->info("Job {$jobId} requires " . count($filesQueue) . " input file(s), waiting for upload...");
            $server->send($fd, $this->encoder->encodeProcessAccept($jobId));
            return;
        }

        // Sin archivos: ejecutar directamente
        $this->jobFds[$jobId] = $fd;
        $this->runJob($server, $fd, $jobId, $jobType, $params, $serverInputFiles, $mode, $outputType);
    }

    private function resolveServerInputFiles(array $files, ?string $subPath = null): array
    {
        if ($files === []) return [];

        $root = $this->serverInputDir === null ? false : realpath($this->serverInputDir);
        if ($root === false || !is_dir($root)) {
            throw new InvalidArgumentException('Directorio de archivos del servidor no configurado');
        }
        $prefix = rtrim($root, DIRECTORY_SEPARATOR) . DIRECTORY_SEPARATOR;
        if ($subPath) {
            $prefix .= $subPath . DIRECTORY_SEPARATOR;
        }
        $resolved = [];
        foreach ($files as $file) {
            if (!is_string($file) || $file === '' || str_contains($file, "\0") || str_starts_with($file, '/')) {
                throw new InvalidArgumentException('Ruta de archivo del servidor inválida');
            }
            $path = realpath($prefix . $file);
            if ($path === false || !str_starts_with($path, $prefix) || !is_file($path) || !is_readable($path)) {
                $this->logger?->error('Archivo del servidor no disponible o fuera del directorio autorizado, requerido: ' . $file . ', prefix: ' . $prefix);
                throw new InvalidArgumentException('Archivo del servidor no disponible o fuera del directorio autorizado');
            }
            $resolved[] = $path;
        }
        return $resolved;
    }

    /**
     * Continúa con la ejecución de un trabajo una vez que se han subido sus archivos de entrada.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param array $t Metadatos acumulados de la transferencia del trabajo.
     * @throws JsonException Si ocurre un error de codificación JSON.
     */
    private function continueProcessJob(Server $server, int $fd, array $t, array $inputFiles): void
    {
        $this->runJob(
            $server, $fd,
            $t['id'], $t['job_type'], $t['job_params'],
            $inputFiles,
            $t['job_mode'], $t['output_type']
        );
        unset($this->transfers[$fd]);
    }

    /**
     * Instancia y despacha un trabajo al ProcessJobManager, gestionando la entrega de resultados al cliente.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param string $jobId Identificador único del trabajo.
     * @param string $jobType Tipo de trabajo a ejecutar.
     * @param array $params Parámetros del trabajo.
     * @param array<string> $inputFiles Rutas a los archivos de entrada locales en el servidor.
     * @param string $mode Modo de ejecución ('sync' o 'async').
     * @param string $outputType Tipo de salida esperada ('file', 'json', 'none').
     * @throws JsonException Si ocurre un error al codificar tramas JSON.
     */
    private function runJob(Server $server, int $fd, string $jobId, string $jobType, array $params, array $inputFiles, string $mode, string $outputType): void
    {
        // Construimos un job genérico anónimo para pasar al manager
        $job = new class($params, $inputFiles, ProcessJobMode::tryFrom($mode), ProcessJobOutput::tryFrom($outputType), $jobId, $jobType) extends AbstractProcessJob {
            public function __construct(array $p, array $f, ProcessJobMode $m, ProcessJobOutput $o, string $id, private readonly string $type)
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
        $this->jobInputs[$jobId] = $inputFiles;

        if (ProcessJobMode::tryFrom($mode) === ProcessJobMode::ASYNC) {
            $server->send($fd, $this->encoder->encodeProcessQueued($jobId));
        } else {
            $server->send($fd, $this->encoder->encodeProcessProcessing($jobId));
        }

        try {
            $this->jobManager->dispatch($job, function (AbstractProcessJob $j, ProcessJobResult $result, ?Throwable $err) use ($server) {
                $fd = $this->jobFds[$j->jobId] ?? null;
                if ($result->success) {
                    $this->logger?->info("Job {$j->jobId} finished: OK");
                } else {
                    $this->logger?->error("Job {$j->jobId} finished: ERROR: " . ($err ? $err->getMessage() : 'error desconocido'), $result->toArray());
                }
                if ($this->doOnJobComplete) {
                    ($this->doOnJobComplete)($j, $result);
                }
                if (!$j->isSync()) {
                    unset($this->jobFds[$j->jobId]);
                    return;
                }
                $this->logger?->debug("Job {$j->jobId} result: " . var_export($result, true));
                if (!$fd || !$server->exist($fd)) {
                    // cliente desconectado, resultado queda guardado para JOB_FETCH
                    $this->logger?->info("Client fd={$fd} disconnected, result for job {$j->jobId} will be available for JOB_FETCH");
                    return;
                }

                if (!$result->success) {
                    $server->send($fd, $this->encoder->encodeProcessError($j->jobId, $result->errorMessage ?? 'Error'));
                    unset($this->jobFds[$j->jobId]);
                    return;
                }

                // Resultado JSON o void: enviar directo
                if ($result->isVoid() || $result->hasData()) {
                    $this->logger?->debug("Job {$j->jobId} result: " . (get_class($result) ?? 'null'));
                    $this->logger?->info("Job {$j->jobId} completed with result.");
                    $server->send($fd, $this->encoder->encodeProcessResult($j->jobId, $result->toArray()));
                    unset($this->jobFds[$j->jobId]);
                    if ($this->doOnJobFinished) {
                        ($this->doOnJobFinished)($j->jobId, $result);
                    }
                    return;
                }

                // Resultado archivo: hacer download al cliente
                if ($result->hasFile()) {
                    $this->logger?->info("Job {$j->jobId} completed with file: {$result->outputFile}");
                    $this->streamResultToClient(
                        $server, $fd, $j->jobId, $result->outputFile, true,
                        $this->jobInputs[$j->jobId] ?? [], $result
                    );
                } else {
                    throw new \Tabula17\Satelles\Utilis\Exception\RuntimeException("Job {$j->jobId} completed without result");
                }
            });
        } catch (Throwable $exception) {
            $this->logger?->error("Job {$jobId} failed with error: {$exception->getMessage()}");
            $server->send($fd, $this->encoder->encodeProcessError($jobId, $exception->getMessage()));
        }
    }

    /**
     * Transmite el archivo resultante de un trabajo hacia el cliente mediante chunks en una corrutina.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param string $jobId Identificador único del trabajo.
     * @param string $filePath Ruta local del archivo a transmitir.
     * @param bool $deleteFile Si el archivo fue generado por el servidor, borrarlo tras la entrega.
     * @param array<string> $protectedFiles Archivos de entrada que jamás se borran.
     * @throws RandomException
     */
    private function streamResultToClient(
        Server            $server,
        int               $fd,
        string            $jobId,
        string            $filePath,
        bool              $deleteFile = false,
        array             $protectedFiles = [],
        ?ProcessJobResult $result = null
    ): void
    {
        // Nunca borrar archivos que no sean generados por el propio servidor
        // (por ejemplo, un serverInputFiles devuelto como resultado).
        $deleteFile = $deleteFile && $this->isManagedResultFile($filePath, $protectedFiles);
        $transferId = $this->uuid();
        $fileSize = filesize($filePath);
        $sha256 = $this->verifier->hashFile($filePath);
        $chunkSize = ChunkEngine::DEFAULT_CHUNK_SIZE;
        $this->logger?->info("Sending file for job {$jobId} to client");
        $filePath
            |> basename(...)
            |> (fn($x) => $this->encoder->encodeDownloadStart($transferId, $x, $fileSize, mime_content_type($filePath) ?: 'application/octet-stream', $chunkSize, $sha256))
            |> (static fn($x) => $server->send($fd, $x));

        Coroutine::create(function () use ($result, $deleteFile, $server, $fd, $filePath, $transferId, $chunkSize, $jobId) {
            $engine = new ChunkEngine($chunkSize);
            $total = 0;
            foreach ($engine->readChunks($filePath) as $chunk) {
                $this->logger?->info("Sending chunk for job {$jobId}");
                if (!$server->exist($fd)) {
                    return;
                }
                $server->send($fd, $this->encoder->encodeDownloadChunk($transferId, $chunk['seq_no'], $chunk['offset'], $chunk['data']));
                $total++;
                Coroutine::sleep(0.001);
            }
            if ($server->exist($fd)) {
                $this->logger?->debug("Sending download done for job {$jobId}");
                $server->send($fd, $this->encoder->encodeDownloadDone($transferId, $total));
                if ($deleteFile) {
                    unlink($filePath);
                }
            } else {
                $this->logger?->debug("Job {$jobId}. Not found client on {$fd}");
            }
            $this->logger?->info("Finished sending file for job {$jobId}");
            unset($this->jobFds[$jobId], $this->jobInputs[$jobId]);
            if ($this->doOnJobFinished) {
                ($this->doOnJobFinished)($jobId, $result);
            }
        });
    }

    // ── Jobs async ────────────────────────────────────────────────────────

    /**
     * Maneja la consulta de estado de un trabajo asíncrono y envía JOB_STATUS_RESPONSE.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete con el identificador del trabajo ('id').
     * @throws JsonException Si ocurre un error al codificar la respuesta JSON.
     */
    private function handleJobStatus(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->get('id');
        $status = $this->jobManager->getStatus($jobId);
        $server->send($fd, $this->encoder->encodeJobStatusResponse($jobId, $status));
    }

    /**
     * Procesa la solicitud de recuperación de resultado de un trabajo asíncrono.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete con el identificador del trabajo ('id').
     * @throws JsonException Si ocurre un error al codificar la respuesta JSON.
     */
    private function handleJobFetch(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->get('id');
        $result = $this->jobManager->getResult($jobId);

        if (!$result) {
            $server->send($fd, $this->encoder->encodeProcessError($jobId, 'Resultado no encontrado'));
            return;
        }

        if (!$result->success) {
            $server->send($fd, $this->encoder->encodeProcessError($jobId, $result->errorMessage ?? 'Error'));
            return;
        }

        if ($result->hasFile()) {
            $this->jobFds[$jobId] = $fd;
            $this->streamResultToClient(
                $server, $fd, $jobId, $result->outputFile, true,
                $this->jobInputs[$jobId] ?? [], $result
            );
        } else {
            $server->send($fd, $this->encoder->encodeProcessResult($jobId, $result->toArray()));
            $this->jobManager->cleanup($jobId);
        }
    }

    /**
     * Maneja la solicitud de cancelación de un trabajo asíncrono.
     *
     * @param Server $server Instancia del servidor Swoole.
     * @param int $fd Descriptor de archivo del cliente.
     * @param Packet $packet Paquete con el identificador del trabajo ('id').
     * @throws JsonException Si ocurre un error al codificar la respuesta JSON.
     */
    private function handleJobCancel(Server $server, int $fd, Packet $packet): void
    {
        $jobId = $packet->get('id');
        $success = $this->jobManager->cancel($jobId);
        $status = $success ? ProcessJobStatus::CANCELLED : ProcessJobStatus::NOT_FOUND;
        $server->send($fd, $this->encoder->encodeJobStatusResponse($jobId, $status));
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    /**
     * Indica si el archivo puede borrarse tras entregarlo: debe estar dentro
     * de workDir y no ser uno de los archivos de entrada del job.
     *
     * @param array<string> $protectedFiles
     */
    private function isManagedResultFile(string $path, array $protectedFiles = []): bool
    {
        $file = realpath($path);
        if ($file === false) {
            return false;
        }
        if (array_any($protectedFiles, static fn($protected) => realpath($protected) === $file)) {
            return false;
        }
        $root = realpath($this->workDir);
        if ($root === false) {
            return false;
        }
        $prefix = rtrim($root, DIRECTORY_SEPARATOR) . DIRECTORY_SEPARATOR;
        return str_starts_with($file, $prefix);
    }

    /**
     * Genera un identificador único universal (UUID v4) compatible.
     *
     * @return string Cadena UUID formateada (ej: `123e4567-e89b-12d3-a456-426614174000`).
     * @throws RandomException Si falla la generación de enteros aleatorios criptográficamente seguros.
     */
    private function uuid(): string
    {
        return sprintf('%04x%04x-%04x-%04x-%04x-%04x%04x%04x',
            random_int(0, 0xffff), random_int(0, 0xffff), random_int(0, 0xffff),
            random_int(0, 0x0fff) | 0x4000, random_int(0, 0x3fff) | 0x8000,
            random_int(0, 0xffff), random_int(0, 0xffff), random_int(0, 0xffff)
        );
    }
}