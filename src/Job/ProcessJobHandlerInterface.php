<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Job;

interface ProcessJobHandlerInterface
{

    /** Debe coincidir con AbstractProcessJob::getJobType() */
    public function jobType(): string;

    /** @throws \InvalidArgumentException */
    public function validate(AbstractProcessJob $job): void;

    /**
     * Ejecuta el job y devuelve el resultado.
     * @param callable $onProgress fn(float $pct, ?string $message)
     */
    public function execute(AbstractProcessJob $job, callable $onProgress): ProcessJobResult;
}