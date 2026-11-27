<?php
/**
 * Ejemplo: ODF → PDF via swoole-file-transfer
 *
 * php example.php server
 * php example.php client archivo.odt salida.pdf
 * php example.php async archivo.odt
 */
declare(strict_types=1);
require_once __DIR__ . '/../vendor/autoload.php';

use Tabula17\Satelles\Traditio\Client\FileTransferClient;
use Tabula17\Satelles\Traditio\Client\FileTransferClientConfig;
use Tabula17\Satelles\Traditio\Job\AbstractProcessJob;
use Tabula17\Satelles\Traditio\Job\ProcessJobHandlerInterface;
use Tabula17\Satelles\Traditio\Job\ProcessJobMode;
use Tabula17\Satelles\Traditio\Job\ProcessJobOutput;
use Tabula17\Satelles\Traditio\Job\ProcessJobRegistry;
use Tabula17\Satelles\Traditio\Job\ProcessJobResult;
use Tabula17\Satelles\Traditio\Server\FileTransferServer;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;
use function Swoole\Coroutine\run;

// ── Job concreto (viviría en satelles-odf-adiutor) ───────────────────────────
class OdfConversionJob extends AbstractProcessJob
{
    public function getJobType(): string
    {
        return 'odf.convert';
    }

    public function validate(): void
    {
        if (empty($this->params['output_format'])) {
            throw new \InvalidArgumentException("'output_format' requerido");
        }
    }
}

// ── Handler concreto (viviría en satelles-odf-adiutor, usa UnoserverLoadBalancer) ──
class OdfConversionHandler implements ProcessJobHandlerInterface
{
    /**
     * @var mixed|string
     */
    private static ?string $cachedSofficePath = null;

    /**
     * Encuentra automáticamente la ruta del binario soffice.
     *
     * @return string La ruta completa al ejecutable.
     * @throws ConversionException Si no se puede encontrar soffice.
     */
    public static function findSofficeBinary(): string
    {
        // 1. Devolver cache si ya se encontró
        if (self::$cachedSofficePath !== null) {
            return self::$cachedSofficePath;
        }

        // 2. Intentar detectar por sistema operativo
        $os = PHP_OS_FAMILY;
        $candidates = [];

        // Comando 'which' o 'where' según SO
        if ($os === 'Windows') {
            // En Windows, intentar con 'where'
            exec('where soffice 2>NUL', $output, $returnVar);
            if ($returnVar === 0 && !empty($output[0])) {
                self::$cachedSofficePath = $output[0];
                return self::$cachedSofficePath;
            }

            // Rutas comunes en Windows
            $candidates = [
                'C:\Program Files\LibreOffice\program\soffice.exe',
                'C:\Program Files (x86)\LibreOffice\program\soffice.exe',
                getenv('LOCALAPPDATA') . '\Programs\LibreOffice\program\soffice.exe',
            ];
        } elseif ($os === 'Darwin') { // macOS
            // En macOS, 'which' suele funcionar si está en PATH
            exec('which soffice 2>/dev/null', $output, $returnVar);
            if ($returnVar === 0 && !empty($output[0])) {
                self::$cachedSofficePath = $output[0];
                return self::$cachedSofficePath;
            }

            // Ruta estándar en macOS
            $candidates = [
                '/Applications/LibreOffice.app/Contents/MacOS/soffice',
                '/opt/homebrew/bin/soffice', // Apple Silicon
                '/usr/local/bin/soffice',     // Intel
            ];
        } else { // Linux y otros Unix-like
            exec('which soffice 2>/dev/null', $output, $returnVar);
            if ($returnVar === 0 && !empty($output[0])) {
                self::$cachedSofficePath = $output[0];
                return self::$cachedSofficePath;
            }

            // Rutas comunes en Linux
            $candidates = [
                '/usr/bin/soffice',
                '/usr/local/bin/soffice',
                '/opt/libreoffice/program/soffice',
                '/snap/bin/libreoffice',
                '/usr/lib/libreoffice/program/soffice',
            ];
        }

        // 3. Verificar las rutas candidatas
        foreach ($candidates as $candidate) {
            if (is_executable($candidate)) {
                self::$cachedSofficePath = $candidate;
                return self::$cachedSofficePath;
            }
        }

        // 4. Si todo falla, lanzar una excepción clara
        throw new RuntimeException(
            'No se pudo encontrar automáticamente el ejecutable de LibreOffice (soffice). '
        );
    }

    public function jobType(): string
    {
        return 'odf.convert';
    }

    public function validate(AbstractProcessJob $job): void
    {
        if (empty($job->params['output_format'])) {
            throw new \InvalidArgumentException("'output_format' requerido");
        }
    }

    public function execute(AbstractProcessJob $job, callable $onProgress): ProcessJobResult
    {
        $input = $job->inputFiles[0] ?? null;
        $onProgress(0.0, "Preparando trabajo...");
        if (!$input || !file_exists($input)) {
            return ProcessJobResult::failure($job->jobId, "Archivo de entrada no encontrado");
        }

        $onProgress(10.0, "Iniciando conversión...");
        $soffice = self::findSofficeBinary();

        // En producción: $this->conversionManager->convertSync($input, $job->params['output_format'])
        // Acá simulamos con soffice directo:
        $output = sys_get_temp_dir() . '/' . $job->jobId . '.' . $job->params['output_format'];
        $onProgress(20.0, "[Job] {$job->jobId}  Convirtiendo {$input} → {$output} usando {$soffice}");
        usleep(200000);
        $cmd = sprintf($soffice . ' --headless --convert-to %s --outdir %s %s 2>&1',
            escapeshellarg($job->params['output_format']),
            escapeshellarg(sys_get_temp_dir()),
            escapeshellarg($input)
        );

        $onProgress(30.0, "Convirtiendo con soffice ($cmd)...");
        exec($cmd, $out, $code);
        if ($code !== 0) {
            return ProcessJobResult::failure($job->jobId, "soffice falló: " . implode("\n", $out));
        }
        $moveCmd = sprintf('mv %s %s', escapeshellarg(sys_get_temp_dir() . '/' . pathinfo($input, PATHINFO_FILENAME) . '.' . $job->params['output_format']), escapeshellarg($output));
        exec($moveCmd, $outMove, $codeMove);
        if ($codeMove !== 0) {
            return ProcessJobResult::failure($job->jobId, "Error al mover el archivo: " . implode("\n", $outMove));
        }
        $deleteTmp = sprintf('rm -f %s', escapeshellarg(sys_get_temp_dir() . '/' . pathinfo($input, PATHINFO_FILENAME) . '.' . $job->params['output_format']));
        exec($deleteTmp, $outDelete, $codeDelete);
        if ($codeDelete !== 0) {
            echo "Error al eliminar el archivo temporal: " . implode("\n", $outDelete) . "\n";
        }


        $onProgress(100.0, "Listo");

        return ProcessJobResult::success(
            jobId: $job->jobId,
            outputType: ProcessJobOutput::FILE,
            outputFile: $output,
        );
    }
}

$mode = $argv[1] ?? 'server';

$tcp = new TCPServerConfig(
    host: '127.0.0.1',
    port: 9501,
);


// ── SERVIDOR ──────────────────────────────────────────────────────────────────
if ($mode === 'server') {
    $registry = new ProcessJobRegistry()->register(new OdfConversionHandler());

    new FileTransferServer(tcpServerConfig: $tcp, workDir: '/tmp/sft_work')
        ->useJobRegistry($registry)
        ->onJobComplete(function (AbstractProcessJob $job, ProcessJobResult $result) {
            $icon = $result->success ? '✓' : '✗';
            echo "[{$icon}] {$job->jobId} ({$job->getJobType()})";
            echo $result->success
                ? " → {$result->outputFile}\n"
                : " ERROR: {$result->errorMessage}\n";
        })
        ->start();
}

// ── CLIENTE SÍNCRONO ──────────────────────────────────────────────────────────
if ($mode === 'client') {
    $input = $argv[2] ?? null;
    $output = $argv[3] ?? '/tmp/resultado.pdf';

    if (!$input || !file_exists($input)) {
        echo "Uso: php example.php client <archivo.odt> [salida.pdf]\n";
        exit(1);
    }
    echo "Convirtiendo {$input} → {$output}\n";
    run(function () use ($input, $output) {
        $client = new FileTransferClient(new FileTransferClientConfig(
            host: '127.0.0.1',
            port: 9501,
            timeout: 120.0,
        ));
        $client->connect();

        $result = $client->submitJob(
            job: new OdfConversionJob(
                params: ['output_format' => 'pdf'],
                inputFiles: [$input],
                mode: ProcessJobMode::SYNC,
                outputType: ProcessJobOutput::FILE,
            ),
            outputPath: $output,
            onProgress: function (float $pct, ?string $msg) {
                printf("\r  [%-20s] %5.1f%%  %s", str_repeat('█', (int)($pct / 5)), $pct, $msg ?? '');
                if ($pct >= 100) {
                    echo "\n";
                }
            },
        );

        $client->disconnect();
        echo "[✓] Guardado en: {$result->outputFile}\n";
    });
}

// ── CLIENTE ASÍNCRONO (encola y consulta después) ─────────────────────────────
if ($mode === 'async') {
    $input = $argv[2] ?? null;
    if (!$input || !file_exists($input)) {
        echo "Uso: php example.php async <archivo.odt>\n";
        exit(1);
    }

    run(function () use ($tcp, $input) {
        $client = new FileTransferClient(new FileTransferClientConfig(
            host: $tcp->host,
            port: $tcp->port,
        ));
        $client->connect();

        $job = new OdfConversionJob(
            params: ['output_format' => 'pdf'],
            inputFiles: [$input],
            mode: ProcessJobMode::ASYNC,
            outputType: ProcessJobOutput::FILE,
        );

        $client->submitJob($job); // devuelve inmediatamente con jobId
        $jobId = $job->jobId;
        $client->disconnect();
        echo "Job encolado: {$jobId}\n";

        // Polling
        echo "Esperando";
        while (true) {
            sleep(2);
            echo '.';
            $client->connect();
            $status = $client->jobStatus($jobId);
            $client->disconnect();
            if ($status === 'completed') {
                break;
            }
            if ($status === 'failed') {
                echo "\n[✗] Falló\n";
                exit(1);
            }
        }

        // Descargar resultado
        $client->connect();
        $result = $client->fetchJobResult($jobId, '/tmp/resultado_async.pdf');
        $client->disconnect();
        echo "\n[✓] Resultado: {$result->outputFile}\n";
    });
}
