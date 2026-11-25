<?php
declare(strict_types=1);

use PHPUnit\Framework\TestCase;
use Tabula17\Satelles\Traditio\Client\FileTransferClient;
use Tabula17\Satelles\Traditio\Job\AbstractProcessJob;
use Tabula17\Satelles\Traditio\Job\ProcessJobMode;
use Tabula17\Satelles\Traditio\Protocol\FrameBuffer;
use Tabula17\Satelles\Traditio\Protocol\PacketEncoder;
use Tabula17\Satelles\Traditio\Protocol\PacketType;

final class FileTransferClientSocketTest extends TestCase
{
    public function testBlockingAndCoroutineClientsCommunicateOverTcp(): void
    {
        if (!function_exists('pcntl_fork')) self::markTestSkipped('Se requiere pcntl');
        foreach ([true, false] as $blocking) {
            $listener = stream_socket_server('tcp://127.0.0.1:0', $errno, $error);
            self::assertNotFalse($listener, $error);
            $port = (int)substr(strrchr(stream_socket_get_name($listener, false), ':'), 1);
            $pid = pcntl_fork();
            self::assertNotSame(-1, $pid);
            if ($pid === 0) {
                $connection = stream_socket_accept($listener, 5);
                if ($connection === false) exit(1);
                stream_set_timeout($connection, 5);
                $buffer = new FrameBuffer();
                $encoder = new PacketEncoder();
                $count = 0;
                while ($count < 2 && ($data = fread($connection, 8192)) !== false && $data !== '') {
                    $buffer->feed($data);
                    foreach ($buffer->drain() as $packet) {
                        if ($count === 0 && $packet->type === PacketType::PING) {
                            $response = $encoder->encodePong();
                        } elseif ($count === 1 && $packet->type === PacketType::PROCESS_REQUEST && $packet->get('server_input_files') === ['template.odt']) {
                            $response = $encoder->encodeProcessQueued($packet->get('job_id'));
                        } else {
                            exit(2);
                        }
                        fwrite($connection, substr($response, 0, 3));
                        usleep(10000);
                        fwrite($connection, substr($response, 3));
                        $count++;
                    }
                }
                fclose($connection);
                fclose($listener);
                exit($count === 2 ? 0 : 3);
            }
            fclose($listener);
            try {
                $run = static function () use ($port, $blocking): void {
                    $client = new FileTransferClient('127.0.0.1', $port, timeout: 2, blocking: $blocking);
                    $client->connect();
                    try {
                        $client->ping();
                        $job = new class(mode: ProcessJobMode::ASYNC, serverInputFiles: ['template.odt']) extends AbstractProcessJob {
                            public function getJobType(): string { return 'report'; }
                            public function validate(): void { }
                        };
                        self::assertTrue($client->submitJob($job)->success);
                    } finally {
                        $client->disconnect();
                    }
                };
                if ($blocking) $run(); else \Swoole\Coroutine\run($run);
            } finally {
                pcntl_waitpid($pid, $status);
            }
            self::assertTrue(pcntl_wifexited($status));
            self::assertSame(0, pcntl_wexitstatus($status));
        }
    }

    public function testPartialWritesAreRetried(): void
    {
        $socket = $this->getMockBuilder(\Swoole\Client::class)->disableOriginalConstructor()->onlyMethods(['send'])->getMock();
        $parts = [];
        $socket->method('send')->willReturnCallback(static function (string $data) use (&$parts): int {
            $parts[] = $data;
            return min(2, strlen($data));
        });
        $client = new FileTransferClient('127.0.0.1', 1, blocking: true);
        (new ReflectionProperty($client, 'socket'))->setValue($client, $socket);
        (new ReflectionMethod($client, 'send'))->invoke($client, 'abcde');
        self::assertSame(['abcde', 'cde', 'e'], $parts);
    }
}