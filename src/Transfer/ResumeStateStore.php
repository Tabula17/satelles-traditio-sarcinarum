<?php

declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Transfer;

/**
 * Almacena y gestiona el estado de transferencias activas y pausadas.
 *
 * Permite reanudar transferencias interrumpidas. El estado se mantiene
 * en memoria por defecto, pero puede persistirse a disco via serialize().
 *
 * Para producción, extender con un backend Redis o SQLite.
 */
final class ResumeStateStore
{
    /** @var array<string, TransferState> */
    private array $states = [];

    /**
     * Crea y registra una nueva transferencia.
     */
    public function create(
        string         $transferId,
        string         $filename,
        int            $fileSize,
        string         $sha256Hash,
        int            $chunkSize,
        TransferAction $direction,  // 'upload' | 'download'
        string         $localPath,
    ): TransferState
    {
        $state = new TransferState(
            transferId: $transferId,
            filename: $filename,
            fileSize: $fileSize,
            sha256Hash: $sha256Hash,
            chunkSize: $chunkSize,
            direction: $direction,
            localPath: $localPath,
            startedAt: time(),
        );

        $this->states[$transferId] = $state;
        return $state;
    }

    /**
     * Recupera el estado de una transferencia existente.
     */
    public function get(string $transferId): ?TransferState
    {
        return $this->states[$transferId] ?? null;
    }

    /**
     * Actualiza el offset de progreso de una transferencia.
     */
    public function updateProgress(string $transferId, int $bytesReceived, int $lastSeqNo): void
    {
        $state = $this->requireState($transferId);
        $state->bytesTransferred = $bytesReceived;
        $state->lastSeqNo = $lastSeqNo;
        $state->lastActivityAt = time();
    }

    /**
     * Marca una transferencia como pausada.
     */
    public function pause(string $transferId): void
    {
        $state = $this->requireState($transferId);
        $state->status = TransferStatus::PAUSED;
    }

    /**
     * Reanuda una transferencia pausada.
     */
    public function resume(string $transferId): TransferState
    {
        $state = $this->requireState($transferId);

        if ($state->status !== TransferStatus::PAUSED) {
            throw new \LogicException(
                "No se puede reanudar una transferencia con estado: {$state->status->value}"
            );
        }

        $state->status = TransferStatus::ACTIVE;
        return $state;
    }

    /**
     * Marca una transferencia como completada exitosamente.
     */
    public function complete(string $transferId): void
    {
        $state = $this->requireState($transferId);
        $state->status = TransferStatus::COMPLETED;
        $state->completedAt = time();
        $state->bytesTransferred = $state->fileSize;
    }

    /**
     * Marca una transferencia como fallida.
     */
    public function fail(string $transferId, string $reason): void
    {
        $state = $this->requireState($transferId);
        $state->status = TransferStatus::FAILED;
        $state->errorReason = $reason;
    }

    /**
     * Elimina el estado de una transferencia del store.
     */
    public function remove(string $transferId): void
    {
        unset($this->states[$transferId]);
    }

    /**
     * Retorna todas las transferencias activas.
     *
     * @return TransferState[]
     */
    public function getActive(): array
    {
        return array_filter(
            $this->states,
            fn(TransferState $s) => $s->status === TransferStatus::ACTIVE
        );
    }

    /**
     * Retorna todas las transferencias pausadas (pendientes de resume).
     *
     * @return TransferState[]
     */
    public function getPaused(): array
    {
        return array_filter(
            $this->states,
            fn(TransferState $s) => $s->status === TransferStatus::PAUSED
        );
    }

    /**
     * Serializa el store completo a JSON (para persistencia).
     */
    public function toJson(): string
    {
        $data = array_map(
            fn(TransferState $s) => $s->toArray(),
            $this->states
        );
        return json_encode($data, JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT);
    }

    /**
     * Restaura el store desde JSON.
     */
    public static function fromJson(string $json): self
    {
        $store = new self();
        $data = json_decode($json, associative: true, flags: JSON_THROW_ON_ERROR);

        foreach ($data as $item) {
            $state = TransferState::fromArray($item);
            $store->states[$state->transferId] = $state;
        }

        return $store;
    }

    private function requireState(string $transferId): TransferState
    {
        $state = $this->states[$transferId] ?? null;

        if ($state === null) {
            throw new \InvalidArgumentException(
                "Transferencia no encontrada: {$transferId}"
            );
        }

        return $state;
    }
}
