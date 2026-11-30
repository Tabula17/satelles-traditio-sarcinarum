<?php
declare(strict_types=1);

use PHPUnit\Framework\TestCase;
use Tabula17\Satelles\Traditio\Server\ServerTlsOptions;
use Tabula17\Satelles\Utilis\Config\TCPSSLConfig;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;

final class ServerTlsOptionsTest extends TestCase
{
    /** @var list<string> */
    private array $tempFiles = [];

    protected function tearDown(): void
    {
        foreach ($this->tempFiles as $file) {
            if (is_file($file)) unlink($file);
        }
        $this->tempFiles = [];
    }

    public function testConfigWithoutCertificatesKeepsPlainTcp(): void
    {
        $tls = ServerTlsOptions::fromConfig(new TCPServerConfig(host: '127.0.0.1', port: 9501));

        self::assertFalse($tls->enabled);
        self::assertSame(0, $tls->socketFlags);
        self::assertArrayNotHasKey('ssl_cert_file', $tls->options);
    }

    public function testMutualTlsMapsCertificatesAndCaToSwooleOptions(): void
    {
        $cert = $this->tempFile();
        $key = $this->tempFile();
        $ca = $this->tempFile();

        $config = new TCPServerConfig(
            host: '127.0.0.1',
            port: 9501,
            options: ['worker_num' => 2],
            ssl: TCPSSLConfig::fromArray([
                'ssl_cert_file' => $cert,
                'ssl_key_file' => $key,
                'ssl_client_cert_file' => $ca,
                'ssl_verify_peer' => true,
            ]),
        );
        $tls = ServerTlsOptions::fromConfig($config);

        self::assertTrue($tls->enabled);
        self::assertSame(SWOOLE_SSL, $tls->socketFlags & SWOOLE_SSL);
        self::assertSame($cert, $tls->options['ssl_cert_file']);
        self::assertSame($key, $tls->options['ssl_key_file']);
        self::assertSame($ca, $tls->options['ssl_client_cert_file']);
        self::assertTrue($tls->options['ssl_verify_peer']);
        self::assertFalse($tls->options['ssl_allow_self_signed']);
        self::assertSame(2, $tls->options['worker_num']);
    }

    public function testTlsFlagsAreOnlyAppliedToTcpSockets(): void
    {
        $config = new TCPServerConfig(
            host: '127.0.0.1',
            port: 9501,
            ssl: TCPSSLConfig::fromArray([
                'ssl_cert_file' => $this->tempFile(),
                'ssl_key_file' => $this->tempFile(),
                'ssl_verify_peer' => false,
            ]),
        );
        $tls = ServerTlsOptions::fromConfig($config);

        self::assertTrue($tls->enabled);
        self::assertSame(SWOOLE_SSL, $tls->socketFlagsFor(SWOOLE_SOCK_TCP));
        self::assertSame(SWOOLE_SSL, $tls->socketFlagsFor(SWOOLE_SOCK_TCP6));
        self::assertSame(0, $tls->socketFlagsFor(SWOOLE_SOCK_UNIX_STREAM));
        self::assertSame(0, $tls->socketFlagsFor(SWOOLE_SOCK_UNIX_DGRAM));
        self::assertSame(0, $tls->socketFlagsFor(SWOOLE_SOCK_UDP));
        self::assertSame(SWOOLE_SSL, $tls->socketFlagsFor(SWOOLE_SOCK_TCP | SWOOLE_SSL));
    }

    public function testCaPathFromOptionsIsStillHonoured(): void
    {
        $cert = $this->tempFile();
        $key = $this->tempFile();
        $ca = $this->tempFile();

        $config = new TCPServerConfig(
            host: '127.0.0.1',
            port: 9501,
            options: ['ssl_client_cert_file' => $ca],
            ssl: TCPSSLConfig::fromArray([
                'ssl_cert_file' => $cert,
                'ssl_key_file' => $key,
            ]),
        );
        $tls = ServerTlsOptions::fromConfig($config);

        self::assertTrue($tls->enabled);
        self::assertSame($ca, $tls->options['ssl_client_cert_file']);
        self::assertTrue($tls->options['ssl_verify_peer']);
    }

    public function testTlsWithoutClientVerificationDoesNotRequireCa(): void
    {
        $cert = $this->tempFile();
        $key = $this->tempFile();

        $config = new TCPServerConfig(
            host: '127.0.0.1',
            port: 9501,
            options: ['ssl_verify_peer' => false],
            ssl: TCPSSLConfig::fromArray(['ssl_cert_file' => $cert, 'ssl_key_file' => $key]),
        );
        $tls = ServerTlsOptions::fromConfig($config);

        self::assertTrue($tls->enabled);
        self::assertFalse($tls->options['ssl_verify_peer']);
        self::assertArrayNotHasKey('ssl_client_cert_file', $tls->options);
    }

    public function testMutualTlsWithoutCaPathFailsWithClearMessage(): void
    {
        $cert = $this->tempFile();
        $key = $this->tempFile();

        $config = new TCPServerConfig(
            host: '127.0.0.1',
            port: 9501,
            ssl: TCPSSLConfig::fromArray([
                'ssl_cert_file' => $cert,
                'ssl_key_file' => $key,
                'ssl_verify_peer' => true,
            ]),
        );

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('mTLS requiere');
        ServerTlsOptions::fromConfig($config);
    }

    private function tempFile(): string
    {
        $path = tempnam(sys_get_temp_dir(), 'sft_tls_');
        self::assertNotFalse($path);
        file_put_contents($path, "dummy\n");
        $this->tempFiles[] = $path;
        return $path;
    }
}
