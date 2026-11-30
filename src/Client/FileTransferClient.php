<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Client;

use InvalidArgumentException;
use JsonException;
use Psr\Log\LoggerInterface;
use Swoole\Client as BlockingClient;
use Swoole\Coroutine\Client as CoroutineClient;
use Tabula17\Satelles\Traditio\Exception\TransferException;
use Tabula17\Satelles\Traditio\Job\{AbstractProcessJob, ProcessJobOutput, ProcessJobResult, ProcessJobStatus};
use Tabula17\Satelles\Traditio\Protocol\{FrameBuffer, Packet, PacketEncoder, PacketType};
use Tabula17\Satelles\Traditio\Transfer\{ChunkEngine, ChecksumVerifier};

/**
 * Cliente TCP de Swoole para transferencia de archivos
 * y envío de trabajos de procesamiento (jobs).
 */
final class FileTransferClient
{
    private CoroutineClient|BlockingClient $socket;
    private PacketEncoder $encoder;
    private ChecksumVerifier $verifier;
    private FrameBuffer $buffer;
    private readonly FileTransferClientConfig $config;
    private readonly ?ClientTlsConfig $tls;
    /** @var Packet[] */
    private array $packetQueue = [];

    /**
     * @param FileTransferClientConfig|array<string, mixed>|string|null $host Configuración del cliente o, por compatibilidad, el host.
     * @param int|null $port Puerto del servidor TCP (solo en la firma legacy).
     * @param float|null $timeout Tiempo máximo de espera en segundos (solo en la firma legacy).
     * @param int|null $chunkSize Tamaño de chunk en bytes (solo en la firma legacy).
     * @param int|null $maxRetries Reintentos por chunk (solo en la firma legacy).
     * @param bool|null $blocking Usa Swoole\Client fuera de corrutinas (solo en la firma legacy).
     * @param ClientTlsConfig|array<string, mixed>|null $tls Configuración TLS/mTLS (solo en la firma legacy).
     */
    public function __construct(
        FileTransferClientConfig|array|string|null $host = null,
        ?int                                      $port = null,
        ?float                                    $timeout = null,
        ?int                                      $chunkSize = null,
        ?int                                      $maxRetries = null,
        ?LoggerInterface                          $logger = null,
        ?bool                                     $blocking = null,
        ClientTlsConfig|array|null                $tls = null
    )
    {
        if ($host instanceof FileTransferClientConfig) {
            if ($port !== null || $timeout !== null || $chunkSize !== null || $maxRetries !== null
                || $logger !== null || $blocking !== null || $tls !== null) {
                throw new InvalidArgumentException('No se pueden mezclar FileTransferClientConfig con parámetros legacy');
            }
            $this->config = $host;
        } elseif (is_array($host)) {
            if ($port !== null || $timeout !== null || $chunkSize !== null || $maxRetries !== null
                || $logger !== null || $blocking !== null || $tls !== null) {
                throw new InvalidArgumentException('No se puede mezclar un array de configuración con parámetros legacy');
            }
            $this->config = FileTransferClientConfig::fromArray($host);
        } else {
            $this->config = new FileTransferClientConfig(
                host: $host ?? 'localhost',
                port: $port,
                async: !($blocking ?? false),
                timeout: $timeout ?? 30.0,
                tls: $tls,
                chunkSize: $chunkSize ?? ChunkEngine::DEFAULT_CHUNK_SIZE,
                maxRetries: $maxRetries ?? 3,
                logger: $logger,
            );
        }

        $this->encoder = new PacketEncoder();
        $this->verifier = new ChecksumVerifier();
        $this->buffer = new FrameBuffer();
        $this->tls = $this->config->tlsConfig();
    }

    /**
     * Establece la conexión con el servidor.
     *
     * @param int|null $sock_type Tipo de socket; null usa el de la configuración.
     * @throws TransferException Si no se puede conectar o falta el puerto en socket que lo requiere.
     */
    public function connect(?int $sock_type = null): void
    {
        $host = $this->config->host;
        $port = $this->config->port;
        $sock_type ??= $this->config->type;

        $requiresPort = $this->requiresPort($sock_type);
        if ($requiresPort && $port === null) {
            throw new TransferException('Puerto del cliente no configurado');
        }
        $connectPort = $requiresPort ? $port : 0;
        $endpoint = $requiresPort ? "{$host}:{$connectPort}" : $host;

        $options = ['timeout' => $this->config->timeout] + $this->config->options;
        $tlsActive = $this->tls !== null && $this->supportsTls($sock_type);
        if ($tlsActive) {
            $sock_type |= SWOOLE_SSL;
            $options = array_merge($options, $this->tls->toSwooleOptions($host));
        }

        $this->socket = $this->isBlocking() ? new BlockingClient($sock_type) : new CoroutineClient($sock_type);
        $this->socket->set($options);
        if (!$this->socket->connect($host, $connectPort, $this->config->timeout)) {
            throw new TransferException("No se pudo conectar a {$endpoint}: " . swoole_strerror($this->socket->errCode));
        }
        $this->config->logger?->info("Connected to {$endpoint}" . ($tlsActive ? ' (TLS/mTLS)' : ''));
    }

    /**
     * Cierra la conexión activa con el servidor si está abierta.
     */
    public function disconnect(): void
    {
        if (isset($this->socket)) {
            $this->socket->close();
        }
    }

    // ── Upload ────────────────────────────────────────────────────────────

    /**
     * Sube un archivo local al servidor mediante transferencia fragmentada (chunks).
     *
     * @param string $localPath Ruta absoluta o relativa al archivo local legible.
     * @return array{transfer_id: string, saved_path: string} Información de la transferencia y ruta guardada en el servidor.
     * @throws TransferException|JsonException Si el archivo no es legible, falla la subida o es rechazado por el servidor.
     */
    public function upload(string $localPath): array
    {
        if (!is_readable($localPath)) {
            throw new TransferException("Archivo no legible: {$localPath}");
        }

        $sha256 = $this->verifier->hashFile($localPath);
        $fileSize = filesize($localPath);
        $filename = basename($localPath);
        $mimeType = mime_content_type($localPath) ?: 'application/octet-stream';

        $this->send($this->encoder->encodeUploadRequest($filename, $fileSize, $mimeType, $this->config->chunkSize, $sha256));
        $accept = $this->receiveExpecting(PacketType::UPLOAD_ACCEPT);
        $transferId = $accept->require('transfer_id');
        $startFrom = (int)$accept->require('resume_from_offset');

        $this->sendChunks($localPath, $transferId, $startFrom);

        $engine = new ChunkEngine($this->config->chunkSize);
        $totalChunks = $engine->totalChunks($fileSize);
        $this->send($this->encoder->encodeUploadDone($transferId, $totalChunks));

        $result = $this->receiveExpecting(PacketType::TRANSFER_OK, PacketType::TRANSFER_ERROR);
        if ($result->type === PacketType::TRANSFER_ERROR) {
            throw new TransferException("Upload rechazado: " . $result->get('message'));
        }

        return ['transfer_id' => $transferId, 'saved_path' => $result->get('saved_path')];
    }

    // ── Download ──────────────────────────────────────────────────────────

    /**
     * Descarga un archivo desde el servidor y verifica su integridad SHA-256.
     *
     * @param string $remoteFile Nombre o identificador del archivo remoto a descargar.
     * @param string $localDest Ruta local de destino donde se guardará el archivo descargado.
     * @return array{path: string, sha256: string} Ruta local final y hash SHA-256 verificado.
     * @throws TransferException|JsonException Si el servidor rechaza la descarga o falla la verificación de integridad.
     */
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
     * Envía un trabajo (job) al servidor y gestiona su ciclo de vida.
     *
     * En modo síncrono (SYNC), espera el resultado final y descarga el archivo resultante
     * en `$outputPath` si la salida es de tipo archivo.
     * En modo asíncrono (ASYNC), retorna inmediatamente tras la confirmación de encolado.
     * Si el job tiene archivos de entrada, los sube antes de comenzar el procesamiento.
     * Las rutas en serverInputFiles se resuelven en el servidor y no se suben.
     *
     * @param AbstractProcessJob $job Instancia del trabajo a procesar.
     * @param string|null $outputPath Ruta local opcional donde guardar el archivo resultante (solo SYNC).
     * @param (callable(float, ?string): void)|null $onProgress Callback opcional invocado en cada notificación de progreso `($porcentaje, $mensaje)`.
     * @return ProcessJobResult Resultado del trabajo procesado o estado encolado.
     * @throws TransferException|JsonException Si el job es rechazado o falla durante la transferencia o ejecución.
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
        $this->config->logger?->info("Submitting job {$job->getJobType()} (mode: {$job->mode->value})");
        // Enviar PROCESS_REQUEST
        $this->send($this->encoder->encodeProcessRequest(
            $job->jobId, $job->getJobType(), $job->params,
            array_map('basename', $job->inputFiles),
            $job->mode->value, $job->outputType->value, $filesMeta, $job->serverInputFiles, $job->serverSubPath
        ));

        // Si hay archivos, esperar PROCESS_ACCEPT y subir chunks
        if ($job->hasInputFiles()) {
            $this->config->logger?->info("Uploading input files");
            $accept = $this->receiveExpecting(PacketType::PROCESS_ACCEPT, PacketType::PROCESS_ERROR);
            $this->config->logger?->info("Input files upload accepted {$accept->type->name}");

            if ($accept->type === PacketType::PROCESS_ERROR) {
                throw new TransferException("Job rechazado: " . $accept->get('message'));
            }
            $this->config->logger?->info("Input files uploaded: " . implode("\n", $job->inputFiles));
            foreach ($job->inputFiles as $filePath) {
                $this->sendChunks($filePath, $job->jobId, 0);
                $engine = new ChunkEngine($this->config->chunkSize);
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
     * Consulta el estado actual de un trabajo asíncrono en el servidor.
     *
     * @param string $jobId Identificador único del trabajo.
     * @return string Estado del trabajo (ej: 'queued', 'processing', 'completed', 'failed', 'cancelled').
     * @throws TransferException Si ocurre un error en la comunicación.
     */
    public function jobStatus(string $jobId): string
    {
        $this->send($this->encoder->encodeJobStatus($jobId));
        return $this->receiveExpecting(PacketType::JOB_STATUS_RESPONSE)->require('status');
    }

    /**
     * Solicita y descarga el resultado de un trabajo asíncrono completado.
     *
     * @param string $jobId Identificador único del trabajo.
     * @param string|null $outputPath Ruta local opcional donde guardar el archivo resultante si aplica.
     * @param (callable(float, ?string): void)|null $onProgress Callback opcional para reportar progreso de descarga.
     * @return ProcessJobResult Resultado obtenido del trabajo.
     * @throws TransferException Si el trabajo no se encuentra o la descarga falla.
     */
    public function fetchJobResult(string $jobId, ?string $outputPath = null, ?callable $onProgress = null): ProcessJobResult
    {
        $this->send($this->encoder->encodeJobFetch($jobId));
        return $this->waitForResult($jobId, $outputPath, $onProgress);
    }

    /**
     * Cancela un trabajo asíncrono pendiente o en ejecución.
     *
     * @param string $jobId Identificador único del trabajo a cancelar.
     * @return string Estado resultante de la cancelación (ej: 'cancelled' o 'not_found').
     * @throws TransferException Si ocurre un error durante la solicitud.
     */
    public function cancelJob(string $jobId): string
    {
        $this->send($this->encoder->encodeJobCancel($jobId));
        return $this->receiveExpecting(PacketType::JOB_STATUS_RESPONSE)->require('status');
    }

    // ── Control ───────────────────────────────────────────────────────────

    /**
     * Envía un paquete de sondeo (PING) y espera la respuesta (PONG) del servidor.
     *
     * @throws TransferException Si la comunicación falla o no responde.
     */
    public function ping(): void
    {
        $this->send($this->encoder->encodePing());
        $this->receiveExpecting(PacketType::PONG);
    }

    // ── Internals ─────────────────────────────────────────────────────────

    /**
     * El cliente de corrutinas se usa cuando la configuración está en modo async.
     */
    private function isBlocking(): bool
    {
        return !$this->config->async;
    }

    /**
     * Los sockets UNIX usan la ruta como host y no requieren puerto.
     */
    private function requiresPort(int $sockType): bool
    {
        return match ($sockType & ~SWOOLE_SSL) {
            SWOOLE_SOCK_UNIX_STREAM, SWOOLE_SOCK_UNIX_DGRAM => false,
            default => true,
        };
    }

    /**
     * TLS solo aplica a sockets TCP; los UNIX son transporte local en claro.
     */
    private function supportsTls(int $sockType): bool
    {
        return match ($sockType & ~SWOOLE_SSL) {
            SWOOLE_SOCK_TCP, SWOOLE_SOCK_TCP6 => true,
            default => false,
        };
    }

    /**
     * Espera el resultado del trabajo procesando paquetes de progreso, resultados o flujos de descarga.
     *
     * @param string $jobId Identificador único del trabajo.
     * @param string|null $outputPath Ruta local de destino para la descarga de archivo resultante.
     * @param (callable(float, ?string): void)|null $onProgress Callback opcional para notificaciones de progreso.
     * @return ProcessJobResult Resultado del trabajo.
     * @throws TransferException Si el trabajo falla, es rechazado o se interrumpe la transferencia.
     * @throws JsonException
     */
    private function waitForResult(string $jobId, ?string $outputPath, ?callable $onProgress): ProcessJobResult
    {
        $this->config->logger?->info("Waiting for job result {$jobId}");
        while (true) {
            $pkt = $this->receiveExpecting(
                PacketType::PROCESS_PROCESSING,
                PacketType::PROCESS_PROGRESS,
                PacketType::PROCESS_RESULT,
                PacketType::PROCESS_ERROR,
                PacketType::DOWNLOAD_START,
                PacketType::TRANSFER_ERROR
            );
            $this->config->logger?->info("Received packet: {$pkt->type->name}");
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
                $remoteFileName = $pkt->require('filename');

                if ($outputPath !== null && is_dir($outputPath)) {
                    $destPath = rtrim($outputPath, DIRECTORY_SEPARATOR) . DIRECTORY_SEPARATOR . $remoteFileName;
                } elseif ($outputPath !== null) {
                    if (pathinfo($remoteFileName, PATHINFO_EXTENSION) !== pathinfo($outputPath, PATHINFO_EXTENSION)) {
                        $outputPath = preg_replace('/\.[^.]+$/', '.' . pathinfo($remoteFileName, PATHINFO_EXTENSION), $outputPath);
                    }
                    $destPath = $outputPath;
                } else {
                    $destPath = sys_get_temp_dir() . DIRECTORY_SEPARATOR . $remoteFileName;
                }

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

    /**
     * Lee y envía un archivo local en fragmentos (chunks) enviando tramas y esperando ACKs.
     *
     * @param string $filePath Ruta del archivo a enviar.
     * @param string $transferId Identificador de la transferencia o trabajo.
     * @param int $startOffset Desplazamiento inicial en bytes (para reanudación).
     * @throws TransferException|JsonException Si un chunk es rechazado tras alcanzar el número máximo de reintentos.
     */
    private function sendChunks(string $filePath, string $transferId, int $startOffset): void
    {
        $engine = new ChunkEngine($this->config->chunkSize);
        foreach ($engine->readChunks($filePath, $startOffset) as $chunk) {
            $attempt = 0;
            while ($attempt < $this->config->maxRetries) {
                $this->send($this->encoder->encodeDataChunk($transferId, $chunk['seq_no'], $chunk['offset'], $chunk['data']));
                $ack = $this->receiveExpecting(PacketType::CHUNK_ACK, PacketType::CHUNK_NACK);
                if ($ack->type === PacketType::CHUNK_ACK) {
                    break;
                }
                $attempt++;
            }
            if ($attempt === $this->config->maxRetries) {
                throw new TransferException("Chunk #{$chunk['seq_no']} rechazado {$this->config->maxRetries} veces");
            }
        }
    }

    /**
     * Envía una trama de datos codificada a través del socket TCP.
     *
     * @param string $frame Trama binaria/texto a enviar.
     * @throws TransferException Si ocurre un error en el socket al enviar.
     */
    private function send(string $frame): void
    {
        $offset = 0;
        $length = strlen($frame);
        while ($offset < $length) {
            $sent = $this->socket->send(substr($frame, $offset));
            if ($sent === false || $sent === 0) {
                throw new TransferException("Error al enviar: " . swoole_strerror($this->socket->errCode));
            }
            $offset += $sent;
        }
        $this->config->logger?->info("Sent: " . strlen($frame) . " bytes");
    }

    /**
     * Espera y extrae el siguiente paquete del búfer que coincida con los tipos esperados.
     *
     * @param PacketType ...$expectedTypes Tipos de paquetes aceptados.
     * @return Packet Paquete recibido que coincide con uno de los tipos esperados.
     * @throws TransferException|JsonException Si la conexión se cierra inesperadamente.
     */
    private function receiveExpecting(PacketType ...$expectedTypes): Packet
    {
        while (true) {
            while (!empty($this->packetQueue)) {
                $packet = array_shift($this->packetQueue);
                if (in_array($packet->type, $expectedTypes, true)) {
                    return $packet;
                }
            }

            $drained = $this->buffer->drain();
            if (!empty($drained)) {
                $this->packetQueue = array_merge($this->packetQueue, $drained);
                continue;
            }

            $data = $this->isBlocking()
                ? $this->socket->recv($this->config->chunkSize + 256)
                : $this->socket->recv($this->config->timeout);
            if ($data === '' || $data === false) {
                throw new TransferException("Conexión cerrada inesperadamente");
            }
            $this->buffer->feed($data);
        }
    }
}