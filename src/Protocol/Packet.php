<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Protocol;

final readonly class Packet
{
    public function __construct(
        public PacketType $type,
        public array      $data,
    )
    {
    }

    public function get(string $key, mixed $default = null): mixed
    {
        return $this->data[$key] ?? $default;
    }

    public function require(string $key): mixed
    {
        if (!array_key_exists($key, $this->data)) {
            throw new \InvalidArgumentException("Campo requerido '{$key}' no presente en paquete");
        }
        return $this->data[$key];
    }

    public function typeName(): string
    {
        return $this->type->name;
    }
}
