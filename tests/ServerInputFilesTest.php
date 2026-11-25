<?php
declare(strict_types=1);

use PHPUnit\Framework\TestCase;
use Tabula17\Satelles\Traditio\Job\AbstractProcessJob;
use Tabula17\Satelles\Traditio\Job\ProcessJobHandlerInterface;
use Tabula17\Satelles\Traditio\Job\ProcessJobOutput;
use Tabula17\Satelles\Traditio\Job\ProcessJobRegistry;
use Tabula17\Satelles\Traditio\Job\ProcessJobResult;
use Tabula17\Satelles\Traditio\Protocol\FrameBuffer;
use Tabula17\Satelles\Traditio\Protocol\Packet;
use Tabula17\Satelles\Traditio\Protocol\PacketEncoder;
use Tabula17\Satelles\Traditio\Protocol\PacketType;
use Tabula17\Satelles\Traditio\Server\FileTransferServer;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;

final class ServerInputFilesTest extends TestCase
{
    public function testServerInputsAreEncodedSeparatelyFromUploads(): void
    {
        $job = new class(serverInputFiles: ['templates/report.odt']) extends AbstractProcessJob {
            public function getJobType(): string { return 'report'; }
            public function validate(): void { }
        };
        $frame = (new PacketEncoder())->encodeProcessRequest($job->jobId, $job->getJobType(), [], [], 'sync', 'file', [], $job->serverInputFiles);
        $buffer = new FrameBuffer();
        $buffer->feed($frame);
        $packet = $buffer->drain()[0];
        self::assertSame([], $packet->get('input_files'));
        self::assertSame(['templates/report.odt'], $packet->get('server_input_files'));
    }

    public function testOnlyReadableFilesWithinConfiguredDirectoryAreResolved(): void
    {
        $root = dirname(__DIR__);
        $server = new FileTransferServer(new TCPServerConfig(host: '127.0.0.1', port: 9501), $root, $root, serverInputDir: $root . '/src');
        $resolve = new ReflectionMethod($server, 'resolveServerInputFiles');
        self::assertSame([realpath($root . '/src/Protocol/Packet.php')], $resolve->invoke($server, ['Protocol/Packet.php']));
        foreach (['../README.md', 'missing', '/etc/passwd', 'Protocol'] as $path) {
            try {
                $resolve->invoke($server, [$path]);
                self::fail("Se aceptó una ruta inválida: {$path}");
            } catch (InvalidArgumentException $e) {
                self::assertNotSame('', $e->getMessage());
            }
        }
    }

    public function testImmediateAndQueuedJobsUseServerFileAndDeliverResult(): void
    {
        $root = dirname(__DIR__);
        $handler = new class implements ProcessJobHandlerInterface {
            public array $inputs = [];
            public function jobType(): string { return 'report'; }
            public function validate(AbstractProcessJob $job): void { }
            public function execute(AbstractProcessJob $job, callable $onProgress): ProcessJobResult
            {
                $this->inputs[] = $job->inputFiles;
                return ProcessJobResult::success($job->jobId, ProcessJobOutput::FILE, outputFile: $job->inputFiles[0]);
            }
        };
        $server = new FileTransferServer(new TCPServerConfig(host: '127.0.0.1', port: 9501), $root, $root, serverInputDir: $root . '/src');
        $server->useJobRegistry((new ProcessJobRegistry())->register($handler));
        $socket = $this->getMockBuilder(\Swoole\Server::class)->disableOriginalConstructor()->onlyMethods(['send', 'exist'])->getMock();
        $frames = [];
        $socket->method('send')->willReturnCallback(function ($fd, $data) use (&$frames) { $frames[] = $data; return true; });
        $socket->method('exist')->willReturn(true);
        $request = new ReflectionMethod($server, 'handleProcessRequest');
        $fetch = new ReflectionMethod($server, 'handleJobFetch');
        $decode = static function (array $frames): array {
            $buffer = new FrameBuffer();
            foreach ($frames as $frame) $buffer->feed($frame);
            return array_map(static fn(Packet $packet) => $packet->type, $buffer->drain());
        };

        \Swoole\Coroutine\run(function () use ($request, $fetch, $server, $socket, &$frames, $decode, $handler, $root) {
            foreach (['sync', 'async'] as $mode) {
                $frames = [];
                $request->invoke($server, $socket, 1, new Packet(PacketType::PROCESS_REQUEST, [
                    'job_id' => 'job_' . $mode, 'job_type' => 'report', 'params' => ['a' => 1],
                    'server_input_files' => ['Protocol/Packet.php'], 'mode' => $mode, 'output_type' => 'file',
                ]));
                \Swoole\Coroutine::sleep(0.2);
                if ($mode === 'async') {
                    // El job es tan rápido que el resultado puede llegar en el mismo intervalo.
                    self::assertContains(PacketType::PROCESS_QUEUED, $decode($frames));
                    $frames = [];
                    $fetch->invoke($server, $socket, 1, new Packet(PacketType::JOB_FETCH, ['id' => 'job_async']));
                    \Swoole\Coroutine::sleep(0.2);
                }
                $types = $decode($frames);
                self::assertContains(PacketType::DOWNLOAD_START, $types);
                self::assertContains(PacketType::DOWNLOAD_DONE, $types);
                self::assertNotContains(PacketType::PROCESS_ACCEPT, $types);
            }
            self::assertSame([[realpath($root . '/src/Protocol/Packet.php')], [realpath($root . '/src/Protocol/Packet.php')]], $handler->inputs);
            // El archivo de entrada del servidor no debe borrarse tras entregarlo como resultado.
            self::assertFileExists($root . '/src/Protocol/Packet.php');
        });
    }
}