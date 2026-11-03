<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Protocol;


use JsonException;
use Tabula17\Satelles\Traditio\Exception\ProtocolException;

final class FrameBuffer
{
    private string $buffer = '';

    public function feed(string $rawData): void
    {
        $this->buffer .= $rawData;
    }

    /**
     * @return Packet[]
     * @throws JsonException
     */
    public function drain(): array
    {
        $packets = [];
        while (true) {
            if (strlen($this->buffer) < FrameSizes::HEADER_SIZE->getBytes()) break;

            $totalLength = unpack('Nlength', substr($this->buffer, 0, 4))['length'];

            if ($totalLength < FrameSizes::HEADER_SIZE->getBytes()) {
                throw new ProtocolException("Frame inválido: longitud {$totalLength}");
            }
            if ($totalLength > FrameSizes::MAX_PAYLOAD->getBytes() + FrameSizes::HEADER_SIZE->getBytes()) {
                throw new ProtocolException("Frame excede tamaño máximo: {$totalLength}");
            }
            if (strlen($this->buffer) < $totalLength) {
                break;
            }

            $frame = substr($this->buffer, 0, $totalLength);
            $this->buffer = substr($this->buffer, $totalLength);
            $packets[] = $this->decodeFrame($frame);
        }
        return $packets;
    }

    public function reset(): void
    {
        $this->buffer = '';
    }

    public function pendingBytes(): int
    {
        return strlen($this->buffer);
    }

    /**
     * @throws JsonException
     */
    private function decodeFrame(string $frame): Packet
    {
        $header = unpack('Nlength/Ctype', substr($frame, 0, FrameSizes::HEADER_SIZE->getBytes()));
        $type = PacketType::tryFrom($header['type']);
        $payload = substr($frame, FrameSizes::HEADER_SIZE->getBytes());

        if ($type->isJsonType()) {
            $data = json_decode($payload, associative: true, flags: JSON_THROW_ON_ERROR);
            return new Packet($type, $data);
        }

        if ($type->isBinaryType()) {
            return $this->decodeChunkPacket($type, $payload);
        }

        if ($type->isPlaintextType()) {
            return new Packet($type, ['id' => $payload]);
        }

        if ($type->isKeepAliveType()) {
            return new Packet($type, []);
        }

        throw new ProtocolException(sprintf('Tipo de paquete desconocido: 0x%02X', $type));
    }

    private function decodeChunkPacket(PacketType $type, string $payload): Packet
    {
        $min = 36 + 4 + 8 + 4;
        if (strlen($payload) < $min) {
            throw new ProtocolException('Payload de chunk demasiado corto');
        }

        $transferId = rtrim(substr($payload, 0, 36), "\0");
        $seqNo = unpack('N', substr($payload, 36, 4))[1];
        $offset = unpack('J', substr($payload, 40, 8))[1];
        $dataEnd = strlen($payload) - 4;
        $data = substr($payload, 48, $dataEnd - 48);
        $crc32Recv = unpack('N', substr($payload, $dataEnd, 4))[1];
        $crc32Calc = crc32($data) & 0xFFFFFFFF;

        if ($crc32Recv !== $crc32Calc) {
            throw new ProtocolException(
                "CRC32 inválido en chunk #{$seqNo}: esperado {$crc32Calc}, recibido {$crc32Recv}"
            );
        }

        return new Packet($type, [
            'transfer_id' => $transferId,
            'seq_no' => $seqNo,
            'offset' => $offset,
            'data' => $data,
            'crc32' => $crc32Recv,
        ]);
    }
}