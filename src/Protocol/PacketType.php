<?php

namespace Tabula17\Satelles\Traditio\Protocol;

enum PacketType: int
{
    // ── Inicio de transferencia ──────────────────────────────────────────
    /** Cliente → Servidor: quiero subir un archivo */
    case UPLOAD_REQUEST = 0x01;
    /** Servidor → Cliente: podés empezar (o resumí desde offset X) */
    case UPLOAD_ACCEPT = 0x02;

    // ── Chunks de datos ──────────────────────────────────────────────────
    /** Cliente → Servidor: fragmento de datos */
    case DATA_CHUNK = 0x10;
    /** Servidor → Cliente: confirmación del chunk recibido */
    case CHUNK_ACK = 0x11;
    /** Servidor → Cliente: checksum inválido, reenviar chunk N */
    case CHUNK_NACK = 0x12;

    // ── Finalización ─────────────────────────────────────────────────────
    /** Cliente → Servidor: todos los chunks enviados */
    case UPLOAD_DONE = 0x20;
    /** Servidor → Cliente: archivo completo y verificado */
    case TRANSFER_OK = 0x21;
    /** Cualquier extremo → : error irrecuperable */
    case TRANSFER_ERROR = 0x22;

    // ── Download ─────────────────────────────────────────────────────────
    /** Cliente → Servidor: quiero descargar un archivo */
    case DOWNLOAD_REQUEST = 0x30;
    /** Servidor → Cliente: empezá a recibir */
    case DOWNLOAD_START = 0x31;
    /** Servidor → Cliente: fragmento de datos */
    case DOWNLOAD_CHUNK = 0x32;
    /** Servidor → Cliente: fin de la descarga */
    case DOWNLOAD_DONE = 0x33;

    // ── Proceso de archivo (upload + procesamiento + download en un solo request) ──
    /** Cliente → Servidor: quiero subir y procesar un archivo */
    case PROCESS_REQUEST = 0x50;
    /** Servidor → Cliente: aceptado, podés empezar a subir */
    case PROCESS_ACCEPT = 0x51;
    /** Servidor → Cliente: archivo recibido, procesando */
    case PROCESS_PROCESSING = 0x52;
    /** Servidor → Cliente: progreso del procesamiento (opcional) */
    case PROCESS_PROGRESS = 0x53;
    case PROCESS_QUEUED = 0x54;
    case PROCESS_RESULT = 0x55;
    case PROCESS_ERROR = 0x56;

    // ── Jobs async ────────────────────────────────────────────────────────
    case JOB_STATUS = 0x60;
    case JOB_STATUS_RESPONSE = 0x61;
    case JOB_FETCH = 0x62;
    case JOB_CANCEL = 0x63;

    // ── Control ──────────────────────────────────────────────────────────
    /** Cliente/Servidor: pausar la transferencia activa */
    case PAUSE = 0x40;
    /** Cliente/Servidor: reanudar la transferencia pausada */
    case RESUME = 0x41;
    /** Keepalive */
    case PING = 0xF0;
    case PONG = 0xF1;

    public function isJsonType(): bool
    {
        return match ($this) {
            self::UPLOAD_REQUEST, self::UPLOAD_ACCEPT, self::CHUNK_ACK, self::CHUNK_NACK,
            self::UPLOAD_DONE, self::TRANSFER_OK, self::TRANSFER_ERROR,
            self::DOWNLOAD_REQUEST, self::DOWNLOAD_START, self::DOWNLOAD_DONE,
            self::PROCESS_REQUEST, self::PROCESS_ACCEPT, self::PROCESS_PROCESSING,
            self::PROCESS_PROGRESS, self::PROCESS_QUEUED, self::PROCESS_RESULT,
            self::PROCESS_ERROR, self::JOB_STATUS_RESPONSE => true,
            default => false,
        };
    }

    public function isBinaryType(): bool
    {
        return match ($this) {
            self::DATA_CHUNK, self::DOWNLOAD_CHUNK => true,
            default => false,
        };
    }

    public function isControlType(): bool
    {
        return match ($this) {
            self::PAUSE, self::RESUME => true,
            default => false,
        };
    }

    public function isPlaintextType(): bool
    {
        return match ($this) {
            self::JOB_STATUS, self::JOB_FETCH, self::JOB_CANCEL,
            self::PAUSE, self::RESUME => true,
            default => false,
        };
    }

    public function isKeepAliveType(): bool
    {
        return match ($this) {
            self::PING, self::PONG => true,
            default => false,
        };
    }

    public function name(): string
    {
        return match ($this) {
            self::UPLOAD_REQUEST => 'UPLOAD_REQUEST',
            self::UPLOAD_ACCEPT => 'UPLOAD_ACCEPT',
            self::DATA_CHUNK => 'DATA_CHUNK',
            self::CHUNK_ACK => 'CHUNK_ACK',
            self::CHUNK_NACK => 'CHUNK_NACK',
            self::UPLOAD_DONE => 'UPLOAD_DONE',
            self::TRANSFER_OK => 'TRANSFER_OK',
            self::TRANSFER_ERROR => 'TRANSFER_ERROR',
            self::DOWNLOAD_REQUEST => 'DOWNLOAD_REQUEST',
            self::DOWNLOAD_START => 'DOWNLOAD_START',
            self::DOWNLOAD_CHUNK => 'DOWNLOAD_CHUNK',
            self::DOWNLOAD_DONE => 'DOWNLOAD_DONE',
            self::PROCESS_REQUEST => 'PROCESS_REQUEST',
            self::PROCESS_ACCEPT => 'PROCESS_ACCEPT',
            self::PROCESS_PROCESSING => 'PROCESS_PROCESSING',
            self::PROCESS_PROGRESS => 'PROCESS_PROGRESS',
            self::PROCESS_QUEUED => 'PROCESS_QUEUED',
            self::PROCESS_RESULT => 'PROCESS_RESULT',
            self::PROCESS_ERROR => 'PROCESS_ERROR',
            self::JOB_STATUS => 'JOB_STATUS',
            self::JOB_STATUS_RESPONSE => 'JOB_STATUS_RESPONSE',
            self::JOB_FETCH => 'JOB_FETCH',
            self::JOB_CANCEL => 'JOB_CANCEL',
            self::PAUSE => 'PAUSE',
            self::RESUME => 'RESUME',
            self::PING => 'PING',
            self::PONG => 'PONG',
        };
    }

}
