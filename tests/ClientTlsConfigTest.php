<?php
declare(strict_types=1);

use PHPUnit\Framework\TestCase;
use Tabula17\Satelles\Traditio\Client\ClientTlsConfig;

final class ClientTlsConfigTest extends TestCase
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

    public function testArrayAliasesAreNormalizedToSwooleOptions(): void
    {
        $ca = $this->tempFile();
        $cert = $this->tempFile();
        $key = $this->tempFile();

        $config = ClientTlsConfig::fromArray([
            'caFile' => $ca,
            'certFile' => $cert,
            'keyFile' => $key,
            'hostName' => 'sft.internal',
            'verify_peer' => true,
        ]);

        self::assertSame([
            'ssl_verify_peer' => true,
            'ssl_allow_self_signed' => false,
            'ssl_host_name' => 'sft.internal',
            'ssl_cafile' => $ca,
            'ssl_cert_file' => $cert,
            'ssl_key_file' => $key,
        ], $config->toSwooleOptions('127.0.0.1'));
    }

    public function testHostNameDefaultsToServerHost(): void
    {
        $config = ClientTlsConfig::fromArray(['verifyPeer' => false, 'allow_self_signed' => true]);
        $options = $config->toSwooleOptions('sft.local');

        self::assertSame('sft.local', $options['ssl_host_name']);
        self::assertFalse($options['ssl_verify_peer']);
        self::assertTrue($options['ssl_allow_self_signed']);
        self::assertArrayNotHasKey('ssl_cafile', $options);
    }

    public function testClientCertificateRequiresMatchingKey(): void
    {
        $cert = $this->tempFile();

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('certFile y keyFile juntos');
        ClientTlsConfig::fromArray(['certFile' => $cert]);
    }

    private function tempFile(): string
    {
        $path = tempnam(sys_get_temp_dir(), 'sft_client_tls_');
        self::assertNotFalse($path);
        file_put_contents($path, "dummy\n");
        $this->tempFiles[] = $path;
        return $path;
    }
}
