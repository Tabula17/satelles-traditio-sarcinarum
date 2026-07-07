<?php

namespace Tabula17\Satelles\Traditio\Job;

use Tabula17\Satelles\Traditio\Exception\JobException;

final class ProcessJobRegistry
{

    /** @var array<string, ProcessJobHandlerInterface> */
    private array $handlers = [];

    public function register(ProcessJobHandlerInterface $handler): self
    {
        $this->handlers[$handler->jobType()] = $handler;
        return $this;
    }

    public function has(string $jobType): bool
    {
        return isset($this->handlers[$jobType]);
    }

    public function get(string $jobType): ProcessJobHandlerInterface
    {
        if (!$this->has($jobType)) {
            throw new JobException("Handler no registrado para job type: '{$jobType}'");
        }
        return $this->handlers[$jobType];
    }

    public function validate(AbstractProcessJob $job): void
    {
        $this->get($job->getJobType())->validate($job);
    }

    /** @return string[] */
    public function registeredTypes(): array
    {
        return array_keys($this->handlers);
    }
}