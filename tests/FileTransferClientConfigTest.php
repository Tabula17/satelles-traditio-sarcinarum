<?php
declare(strict_types=1);

use PHPUnit\Framework\TestCase;
use Tabula17\Satelles\Traditio\Client\ClientTlsConfig;
use Tabula17\Satelles\Traditio\Client\FileTransferClient;
use Tabula17\Satelles\Traditio\Client\FileTransferClientConfig;

final class FileTransferClientConfigTest extends TestCase
{
    public function testConfigKeepsConstructorValues(): void
    {
        $config = new FileTransferClientConfig(
            host: '127.0.0.1',
            port: 9501,
            async: false,
            timeout: 2.5,
            chunkSize: 4096,
            maxRetries: 5,
        );

        self::assertSame('127.0.0.1', $config->host);
        self::assertSame(9501, $config->port);
        self::assertFalse($config->async);
        self::assertSame(2.5, $config->timeout);
        self::assertSame(4096, $config->chunkSize);
        self::assertSame(5, $config->maxRetries);
    }

    public function testClientUsesInjectedConfig(): void
    {
        $tls = new ClientTlsConfig(hostName: 'sft.internal');
        $config = new FileTransferClientConfig(
            host: 'sft.internal',
            port: 9501,
            async: false,
            tls: $tls,
        );

        $client = new FileTransferClient($config);
        $storedConfig = (new ReflectionProperty($client, 'config'))->getValue($client);
        $storedTls = (new ReflectionProperty($client, 'tls'))->getValue($client);

        self::assertSame($config, $storedConfig);
        self::assertSame($tls, $storedTls);
        self::assertTrue((new ReflectionMethod($client, 'isBlocking'))->invoke($client));
    }

    public function testClientAcceptsConfigArray(): void
    {
        $client = new FileTransferClient([
            'host' => 'example.com',
            'port' => 1234,
            'async' => false,
            'maxRetries' => 7,
        ]);

        $config = (new ReflectionProperty($client, 'config'))->getValue($client);

        self::assertInstanceOf(FileTransferClientConfig::class, $config);
        self::assertSame('example.com', $config->host);
        self::assertSame(1234, $config->port);
        self::assertFalse($config->async);
        self::assertSame(7, $config->maxRetries);
    }

    public function testUnixSocketDoesNotRequirePort(): void
    {
        $config = new FileTransferClientConfig(
            host: '/tmp/sft.sock',
            type: SWOOLE_SOCK_UNIX_STREAM,
        );
        $client = new FileTransferClient($config);
        $requiresPort = new ReflectionMethod($client, 'requiresPort');

        self::assertSame('/tmp/sft.sock', $config->host);
        self::assertNull($config->port);
        self::assertFalse($requiresPort->invoke($client, SWOOLE_SOCK_UNIX_STREAM));
        self::assertFalse($requiresPort->invoke($client, SWOOLE_SOCK_UNIX_DGRAM));
        self::assertTrue($requiresPort->invoke($client, SWOOLE_SOCK_TCP));
        self::assertTrue($requiresPort->invoke($client, SWOOLE_SOCK_TCP | SWOOLE_SSL));

        $supportsTls = new ReflectionMethod($client, 'supportsTls');
        self::assertFalse($supportsTls->invoke($client, SWOOLE_SOCK_UNIX_STREAM));
        self::assertFalse($supportsTls->invoke($client, SWOOLE_SOCK_UDP));
        self::assertTrue($supportsTls->invoke($client, SWOOLE_SOCK_TCP));
        self::assertTrue($supportsTls->invoke($client, SWOOLE_SOCK_TCP6));
    }

    public function testMixingConfigAndLegacyArgumentsIsRejected(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new FileTransferClient(new FileTransferClientConfig(host: '127.0.0.1', port: 9501), port: 9502);
    }
}
