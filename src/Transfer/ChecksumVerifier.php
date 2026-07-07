<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Transfer;

use HashContext;
use Tabula17\Satelles\Traditio\Exception\ChecksumException;
use Tabula17\Satelles\Traditio\Exception\TransferException;

/**
 * Verifica la integridad de archivos usando SHA-256.
 *
 * El hash se calcula sobre el archivo completo y se verifica
 * al final de la transferencia. Durante la transferencia, cada
 * chunk usa CRC32 para detección rápida de corrupción.
 */
final class ChecksumVerifier
{
    public function hashFile(string $filePath): string
    {
        if (!is_readable($filePath)) {
            throw new ChecksumException("Archivo no legible: {$filePath}");
        }
        $hash = hash_file('sha256', $filePath);
        if ($hash === false) {
            throw new ChecksumException("Error calculando SHA-256: {$filePath}");
        }
        return $hash;
    }

    public function verifyFile(string $filePath, string $expectedHash): void
    {
        $actual = $this->hashFile($filePath);
        if (!hash_equals(strtolower($expectedHash), strtolower($actual))) {
            throw new ChecksumException("SHA-256 inválido: esperado={$expectedHash}, calculado={$actual}");
        }
        echo "SHA-256 del archivo transferido correcto\n";
    }

    public function newContext(): HashContext        { return hash_init('sha256'); }
    public function feedChunk(HashContext $ctx, string $data): void { hash_update($ctx, $data); }
    public function finalizeContext(HashContext $ctx): string       { return hash_final(clone $ctx); }

    public function verifyContext(HashContext $ctx, string $expected): void
    {
        $actual = $this->finalizeContext($ctx);
        if (!hash_equals(strtolower($expected), strtolower($actual))) {
            throw new ChecksumException("SHA-256 del archivo transferido no coincide");
        }
    }
}
