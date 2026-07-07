<?php

namespace Tabula17\Satelles\Traditio\Protocol;

enum FrameSizes: int
{

    // ── Constantes del frame ─────────────────────────────────────────────
    /** Tamaño del header: 4 bytes (length) + 1 byte (type) */
    case HEADER_SIZE = 5;
    /** Tamaño máximo de payload por paquete (16 MB) */
    case MAX_PAYLOAD = 16; //16 * 1024 * 1024;

    public function getBytes(): int
    {
        return match ($this) {
            self::HEADER_SIZE => 5,
            self::MAX_PAYLOAD => self::MAX_PAYLOAD->value * 1024 * 1024,
        };
    }
}
