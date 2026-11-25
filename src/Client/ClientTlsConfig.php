<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Client;

use InvalidArgumentException;

/**
 * Configuración TLS/mTLS del lado cliente.
 *
 * Acepta tanto nombres de propiedad (`caFile`, `certFile`, ...) como alias
 * `ssl_*` para poder reutilizar arrays de configuración existentes.
 */
final class ClientTlsConfig
{
    /**
     * @throws InvalidArgumentException Si certificado/clave no existen o no se dan juntos.
     */
    public function __construct(
        public readonly ?string     $caFile = null,
        public readonly ?string     $certFile = null,
        public readonly ?string     $keyFile = null,
        public readonly ?string     $passphrase = null,
        public readonly bool        $verifyPeer = true,
        public readonly bool        $allowSelfSigned = false,
        public readonly ?string     $hostName = null,
        public readonly int|string|null $protocols = null,
    )
    {
        if (($this->certFile === null) !== ($this->keyFile === null)) {
            throw new InvalidArgumentException('mTLS requiere certFile y keyFile juntos');
        }

        foreach (['caFile' => $this->caFile, 'certFile' => $this->certFile, 'keyFile' => $this->keyFile] as $name => $path) {
            if ($path !== null && !is_file($path)) {
                throw new InvalidArgumentException(sprintf('El archivo TLS "%s" no existe: %s', $name, $path));
            }
        }
    }

    /**
     * @param array<string, mixed> $config
     */
    public static function fromArray(array $config): self
    {
        return new self(
            caFile: self::pick($config, 'caFile', 'ca_file', 'cafile', 'ssl_cafile', 'ssl_ca_file'),
            certFile: self::pick($config, 'certFile', 'cert_file', 'local_cert', 'ssl_cert_file'),
            keyFile: self::pick($config, 'keyFile', 'key_file', 'local_pk', 'ssl_key_file'),
            passphrase: self::pick($config, 'passphrase', 'ssl_passphrase'),
            verifyPeer: (bool)($config['verifyPeer'] ?? $config['verify_peer'] ?? true),
            allowSelfSigned: (bool)($config['allowSelfSigned'] ?? $config['allow_self_signed'] ?? false),
            hostName: self::pick($config, 'hostName', 'host_name', 'peer_name', 'ssl_host_name'),
            protocols: $config['protocols'] ?? $config['ssl_protocols'] ?? null,
        );
    }

    /**
     * @return array<string, mixed> Opciones `ssl_*` para Swoole\Client::set().
     */
    public function toSwooleOptions(string $host): array
    {
        $options = [
            'ssl_verify_peer' => $this->verifyPeer,
            'ssl_allow_self_signed' => $this->allowSelfSigned,
            // Debe coincidir con el CN/SAN del certificado del servidor.
            'ssl_host_name' => $this->hostName ?? $host,
        ];

        if ($this->caFile !== null) {
            $options['ssl_cafile'] = $this->caFile;
        }
        if ($this->certFile !== null) {
            $options['ssl_cert_file'] = $this->certFile;
        }
        if ($this->keyFile !== null) {
            $options['ssl_key_file'] = $this->keyFile;
        }
        if ($this->passphrase !== null) {
            $options['ssl_passphrase'] = $this->passphrase;
        }
        if ($this->protocols !== null) {
            $options['ssl_protocols'] = $this->protocols;
        }

        return $options;
    }

    private static function pick(array $config, string ...$keys): ?string
    {
        foreach ($keys as $key) {
            $value = $config[$key] ?? null;
            if (is_string($value) && $value !== '') {
                return $value;
            }
        }
        return null;
    }
}
