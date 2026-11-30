<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Server;

use InvalidArgumentException;
use Tabula17\Satelles\Utilis\Config\TCPSSLConfig;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;

/**
 * Resuelve la configuración TLS/mTLS de TCPServerConfig a opciones de Swoole.
 *
 * TCPServerConfig expone una sección `ssl` (TCPSSLConfig) que FileTransferServer
 * antes ignoraba. Esta clase la traduce a `ssl_*` de Swoole y añade el flag
 * SWOOLE_SSL al tipo de socket, sin modificar el protocolo de transferencia.
 */
final class ServerTlsOptions
{
    /**
     * @param bool $enabled Indica si TLS queda efectivamente habilitado.
     * @param int $socketFlags Flags adicionales para el socket (SWOOLE_SSL cuando aplica).
     * @param array<string, mixed> $options Opciones finales para Swoole\Server::set().
     */
    public function __construct(
        public readonly bool  $enabled,
        public readonly int   $socketFlags,
        public readonly array $options,
    )
    {
    }

    /**
     * Devuelve los flags TLS solo para sockets donde Swoole puede negociar TLS.
     * Los listeners UNIX son de transporte local y deben permanecer en claro.
     */
    public function socketFlagsFor(int $sockType): int
    {
        if (!$this->enabled) {
            return 0;
        }

        return match ($sockType & ~SWOOLE_SSL) {
            SWOOLE_SOCK_TCP, SWOOLE_SOCK_TCP6 => $this->socketFlags,
            default => 0,
        };
    }

    public static function fromConfig(TCPServerConfig $config): self
    {
        $base = (array)($config->get('options') ?? []);
        $ssl = $config->get('ssl');

        if (!$ssl instanceof TCPSSLConfig) {
            return self::fromRawOptions($base);
        }

        $declared = $ssl->toArray();
        if (($declared['enabled'] ?? false) !== true) {
            return new self(false, 0, $base);
        }
        // __serialize() solo incluye valores distintos del default, así que permite
        // distinguir lo escrito explícitamente de los defaults de TCPSSLConfig
        // (por ejemplo ssl_allow_self_signed=true).
        // ssl_client_cert_file ya es una ruta string en TCPSSLConfig.
        $explicit = $ssl->__serialize();

        return self::build(
            $base,
            self::firstString($declared['ssl_cert_file'] ?? null, $base['ssl_cert_file'] ?? null),
            self::firstString($declared['ssl_key_file'] ?? null, $base['ssl_key_file'] ?? null),
            self::verifyPeer($base, $declared),
            self::allowSelfSigned($base, $declared, $explicit),
            self::clientCaFile($base, $declared),
        );
    }

    /**
     * Permite configurar TLS solo con claves `ssl_*` dentro de `options`,
     * útil cuando no se quiere usar TCPSSLConfig.
     *
     * @param array<string, mixed> $base
     */
    private static function fromRawOptions(array $base): self
    {
        return self::build(
            $base,
            self::firstString($base['ssl_cert_file'] ?? null),
            self::firstString($base['ssl_key_file'] ?? null),
            (bool)($base['ssl_verify_peer'] ?? false),
            (bool)($base['ssl_allow_self_signed'] ?? false),
            self::clientCaFile($base, []),
        );
    }

    /**
     * @param array<string, mixed> $base
     * @param array<string, mixed> $declared
     */
    private static function verifyPeer(array $base, array $declared): bool
    {
        return array_key_exists('ssl_verify_peer', $base)
            ? (bool)$base['ssl_verify_peer']
            : (bool)($declared['ssl_verify_peer'] ?? false);
    }

    /**
     * @param array<string, mixed> $base
     * @param array<string, mixed> $declared
     * @param array<string, mixed> $explicit
     */
    private static function allowSelfSigned(array $base, array $declared, array $explicit = []): bool
    {
        if (array_key_exists('ssl_allow_self_signed', $base)) {
            return (bool)$base['ssl_allow_self_signed'];
        }
        return array_key_exists('ssl_allow_self_signed', $explicit)
            ? (bool)($declared['ssl_allow_self_signed'] ?? false)
            : false;
    }

    /**
     * @param array<string, mixed> $base
     * @param array<string, mixed> $declared
     */
    private static function clientCaFile(array $base, array $declared): ?string
    {
        return self::firstString(
            $base['ssl_client_cert_file'] ?? null,
            $declared['ssl_client_cert_file'] ?? null,
            $base['ssl_ca_file'] ?? null,
            $base['ssl_cafile'] ?? null,
        );
    }

    /**
     * @param array<string, mixed> $base
     */
    private static function build(
        array   $base,
        ?string $cert,
        ?string $key,
        bool    $verifyPeer,
        bool    $allowSelfSigned,
        ?string $caFile,
    ): self
    {
        if ($cert === null || $key === null) {
            return new self(false, 0, $base);
        }

        if ($verifyPeer && $caFile === null) {
            throw new InvalidArgumentException(
                'mTLS requiere la ruta al certificado del CA en "ssl_client_cert_file" '
                . '(o "ssl_ca_file"/"ssl_cafile") dentro de TCPServerConfig::options'
            );
        }

        $options = $base;
        $options['ssl_cert_file'] = $cert;
        $options['ssl_key_file'] = $key;
        $options['ssl_verify_peer'] = $verifyPeer;
        $options['ssl_allow_self_signed'] = $allowSelfSigned;

        if ($caFile !== null) {
            $options['ssl_client_cert_file'] = $caFile;
        } else {
            unset($options['ssl_client_cert_file']);
        }

        return new self(true, SWOOLE_SSL, $options);
    }

    private static function firstString(mixed ...$values): ?string
    {
        foreach ($values as $value) {
            if (is_string($value) && $value !== '') {
                return $value;
            }
        }
        return null;
    }
}
