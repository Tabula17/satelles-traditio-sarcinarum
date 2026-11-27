<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Client;

use InvalidArgumentException;
use Psr\Log\LoggerInterface;
use Tabula17\Satelles\Traditio\Transfer\ChunkEngine;
use Tabula17\Satelles\Utilis\Config\TCPClientConfig;

class FileTransferClientConfig extends TCPClientConfig
{
    /**
     * @param array<string, mixed>|null $options Opciones crudas para Swoole\Client::set().
     */
    public function __construct(
        string                                    $host = 'localhost',
        ?int                                      $port = null,
        int                                       $type = SWOOLE_SOCK_TCP,
        bool                                      $async = true,
        float                                     $timeout = 30.0,
        ?array                                    $options = null,
        protected(set) ClientTlsConfig|array|null $tls = null,
        protected(set) int                        $chunkSize = ChunkEngine::DEFAULT_CHUNK_SIZE {
            set => $value > 0
                ? $value
                : throw new InvalidArgumentException('El tamaño de chunk debe ser mayor a 0');
        },
        protected(set) int                        $maxRetries = 3 {
            set => $value > 0
                ? $value
                : throw new InvalidArgumentException('maxRetries debe ser mayor a 0');
        },
        protected(set) ?LoggerInterface           $logger = null,
    )
    {
        parent::__construct($host, $port, $type, $async, $timeout, $options ?? [], null);
    }

    /**
     * @param array<string, mixed> $config
     */
    public static function fromArray(array $config): static
    {
        return new static(
            host: $config['host'] ?? 'localhost',
            port: $config['port'] ?? null,
            type: $config['type'] ?? SWOOLE_SOCK_TCP,
            async: $config['async'] ?? true,
            timeout: $config['timeout'] ?? 30.0,
            options: $config['options'] ?? null,
            tls: $config['tls'] ?? $config['ssl'] ?? null,
            chunkSize: $config['chunkSize'] ?? $config['chunk_size'] ?? ChunkEngine::DEFAULT_CHUNK_SIZE,
            maxRetries: $config['maxRetries'] ?? $config['max_retries'] ?? 3,
            logger: $config['logger'] ?? null,
        );
    }

    /**
     * Normaliza la configuración TLS recibida como array o instancia.
     */
    public function tlsConfig(): ?ClientTlsConfig
    {
        return is_array($this->tls) ? ClientTlsConfig::fromArray($this->tls) : $this->tls;
    }
}
