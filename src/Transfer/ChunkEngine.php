<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Transfer;

use Generator;
use Tabula17\Satelles\Traditio\Exception\TransferException;

/**
 * Divide un archivo en chunks y los itera de forma eficiente en memoria.
 *
 * Nunca carga el archivo completo en memoria; usa fread() con un
 * buffer de tamaño $chunkSize. Diseñado para archivos de múltiples GB.
 */
final class ChunkEngine
{
    public const int|float DEFAULT_CHUNK_SIZE = 512 * 1024;
    public const int|float MIN_CHUNK_SIZE = 4 * 1024;
    public const int|float MAX_CHUNK_SIZE = 8 * 1024 * 1024;

    public function __construct(private readonly int $chunkSize = self::DEFAULT_CHUNK_SIZE)
    {
        if ($this->chunkSize < self::MIN_CHUNK_SIZE || $this->chunkSize > self::MAX_CHUNK_SIZE) {
            throw new \InvalidArgumentException('chunkSize fuera de rango');
        }
    }

    /** @return Generator yields ['seq_no', 'offset', 'data', 'is_last'] */
    public function readChunks(string $filePath, int $startOffset = 0): Generator
    {
        if (!is_readable($filePath)) throw new TransferException("Archivo no legible: {$filePath}");

        $handle = fopen($filePath, 'rb');
        if (!$handle) {
            throw new TransferException("No se pudo abrir: {$filePath}");
        }

        try {
            if ($startOffset > 0) {
                fseek($handle, $startOffset);
            }
            $seqNo = (int)floor($startOffset / $this->chunkSize);
            $offset = $startOffset;

            while (!feof($handle)) {
                $data = fread($handle, $this->chunkSize);
                if ($data === false || $data === '') {
                    break;
                }
                yield ['seq_no' => $seqNo, 'offset' => $offset, 'data' => $data, 'is_last' => feof($handle)];
                $offset += strlen($data);
                $seqNo++;
            }
        } finally {
            fclose($handle);
        }
    }

    public function writeChunk(string $destPath, int $offset, string $data): void
    {
        $dir = dirname($destPath);
        if (!is_dir($dir) && !mkdir($dir, 0755, true) && !is_dir($dir)) {
            throw new TransferException("No se pudo crear directorio: {$dir}");
        }
        $handle = fopen($destPath, 'c+b');
        if (!$handle) {
            throw new TransferException("No se pudo abrir para escritura: {$destPath}");
        }
        try {
            fseek($handle, $offset);
            $written = fwrite($handle, $data);
            if ($written !== strlen($data)) {
                throw new TransferException("Escritura incompleta en {$destPath}");
            }
        } finally {
            fclose($handle);
        }
    }

    public function totalChunks(int $fileSize): int
    {
        return $fileSize === 0 ? 0 : (int)ceil($fileSize / $this->chunkSize);
    }

    public function getChunkSize(): int
    {
        return $this->chunkSize;
    }
}