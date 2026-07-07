<?php
declare(strict_types=1);

namespace Tabula17\Satelles\Traditio\Job;


use Swoole\Coroutine;

/**
 * Orquesta la ejecución de jobs:
 * - MODE_SYNC:  ejecuta inline en una coroutine, devuelve resultado directo.
 * - MODE_ASYNC: encola el job y devuelve jobId; el resultado se consulta después.
 */
final class ProcessJobManager
{
    /** @var array<string, ProcessJobResult> resultados en memoria (modo async inline) */
    private array $results = [];

    /** @var array<string, AbstractProcessJob> jobs encolados pendientes */
    private array $queue = [];

    /** Callback que el servidor usa para enviar progreso al fd del cliente */
    private ?\Closure $progressSender = null;

    public function __construct(
        private readonly ProcessJobRegistry $registry,
    ) {}

    /**
     * Inyectar desde el servidor para poder enviar PROCESS_PROGRESS al cliente.
     * fn(string $jobId, float $pct, ?string $message): void
     */
    public function setProgressSender(\Closure $callback): void
    {
        $this->progressSender = $callback;
    }

    // ── Ejecución ─────────────────────────────────────────────────────────

    /**
     * Ejecuta o encola según el modo del job.
     * Para MODE_SYNC devuelve el resultado inmediatamente (dentro de una coroutine).
     * Para MODE_ASYNC encola y devuelve null (el cliente consultará por jobId).
     */
    public function dispatch(AbstractProcessJob $job, callable $onComplete): void
    {
        $this->registry->validate($job);

        if ($job->isSync()) {
            $this->runInline($job, $onComplete);
        } else {
            $this->enqueue($job, $onComplete);
        }
    }

    private function runInline(AbstractProcessJob $job, callable $onComplete): void
    {
        $job->markRunning();
        $handler  = $this->registry->get($job->getJobType());
        $started  = microtime(true);

        Coroutine::create(function() use ($job, $handler, $onComplete, $started) {
            try {
                $result = $handler->execute(
                    job:        $job,
                    onProgress: function(float $pct, ?string $msg = null) use ($job) {
                        if ($this->progressSender !== null) {
                            ($this->progressSender)($job->jobId, $pct, $msg);
                        }
                    },
                );

                $job->markCompleted();
                $onComplete($job, $result, null);

            } catch (\Throwable $e) {
                $job->markFailed();
                $result = ProcessJobResult::failure(
                    $job->jobId,
                    $e->getMessage(),
                    (microtime(true) - $started) * 1000,
                );
                $onComplete($job, $result, $e);
            }
        });
    }

    private function enqueue(AbstractProcessJob $job, callable $onComplete): void
    {
        $job->markQueued();
        $this->queue[$job->jobId] = $job;

        // Worker coroutine que procesa la cola FIFO
        Coroutine::create(function() use ($job, $onComplete) {
            $handler = $this->registry->get($job->getJobType());
            $started = microtime(true);
            $job->markRunning();

            try {
                $result = $handler->execute(
                    job:        $job,
                    onProgress: function(float $pct, ?string $msg = null) use ($job) {
                        if ($this->progressSender !== null) {
                            ($this->progressSender)($job->jobId, $pct, $msg);
                        }
                    },
                );

                $job->markCompleted();
                $this->results[$job->jobId] = $result;
                $onComplete($job, $result, null);

            } catch (\Throwable $e) {
                $job->markFailed();
                $result = ProcessJobResult::failure(
                    $job->jobId,
                    $e->getMessage(),
                    (microtime(true) - $started) * 1000,
                );
                $this->results[$job->jobId] = $result;
                $onComplete($job, $result, $e);
            } finally {
                unset($this->queue[$job->jobId]);
            }
        });
    }

    // ── Consultas async ───────────────────────────────────────────────────

    public function getStatus(string $jobId): ProcessJobStatus
    {
        if (isset($this->results[$jobId])) {
            return $this->results[$jobId]->success
                ? ProcessJobStatus::COMPLETED
                : ProcessJobStatus::FAILED;
        }
        if (isset($this->queue[$jobId])) {
            return $this->queue[$jobId]->getStatus();
        }
        return ProcessJobStatus::NOT_FOUND;
    }

    public function getResult(string $jobId): ?ProcessJobResult
    {
        return $this->results[$jobId] ?? null;
    }

    public function cancel(string $jobId): bool
    {
        if (isset($this->queue[$jobId])) {
            $this->queue[$jobId]->cancel();
            unset($this->queue[$jobId]);
            return true;
        }
        return false;
    }

    public function cleanup(string $jobId): void
    {
        unset($this->results[$jobId], $this->queue[$jobId]);
    }
}