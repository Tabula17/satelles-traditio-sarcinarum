# Satelles Traditio Sarcinarum

Librería para transferencia de archivos entre microservicios usando Swoole TCP Server.

`satelles-traditio-sarcinarum` (del latín: *escolta de entrega de paquetes*) facilita el envío de archivos y la ejecución de trabajos (jobs) de procesamiento remoto de manera síncrona o asíncrona, aprovechando la alta performance de Swoole.

## Requisitos

- **PHP** >= 8.4
- **Extensiones de PHP**:
  - `swoole` >= 6.0
  - `json`
  - `posix`
  - `fileinfo`
- **Composer** para la gestión de dependencias.

## Instalación

Puedes instalar la librería a través de Composer:

```bash
composer require xvii/satelles-traditio-sarcinarum
```

*Nota: Esta librería utiliza un repositorio privado. Asegúrate de tener configurado el acceso a `https://tabula17.repo.repman.io` en tu `composer.json`.*

## Conceptos Clave

- **FileTransferServer**: Servidor TCP que recibe archivos y procesa peticiones de trabajos.
- **FileTransferClient**: Cliente para enviar archivos, solicitar procesamientos y descargar resultados.
- **AbstractProcessJob**: Clase base para definir trabajos (ej: conversión de archivos, generación de reportes).
- **ProcessJobHandlerInterface**: Interfaz para implementar la lógica que procesará cada tipo de trabajo en el servidor.

## Uso

### 1. Definir un Job y su Handler

```php
use Tabula17\Satelles\Traditio\Job\AbstractProcessJob;
use Tabula17\Satelles\Traditio\Job\ProcessJobHandlerInterface;
use Tabula17\Satelles\Traditio\Job\ProcessJobResult;

// El Job define los parámetros y archivos de entrada
class MyJob extends AbstractProcessJob {
    public function getJobType(): string { return 'my.custom.job'; }
    public function validate(): void { /* validar params */ }
}

// El Handler contiene la lógica de ejecución en el servidor
class MyJobHandler implements ProcessJobHandlerInterface {
    public function jobType(): string { return 'my.custom.job'; }
    public function validate(AbstractProcessJob $job): void { }
    public function execute(AbstractProcessJob $job, callable $onProgress): ProcessJobResult {
        // Lógica de procesamiento...
        $onProgress(50.0, "Procesando...");
        return ProcessJobResult::success($job->jobId, ProcessJobOutput::FILE, '/path/to/result.pdf');
    }
}
```

### 2. Configurar el Servidor

```php
use Tabula17\Satelles\Traditio\Server\FileTransferServer;
use Tabula17\Satelles\Traditio\Job\ProcessJobRegistry;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;

$tcp = new TCPServerConfig(host: '0.0.0.0', port: 9501);
$registry = (new ProcessJobRegistry())->register(new MyJobHandler());

$server = new FileTransferServer(
    tcpServerConfig: $tcp, 
    uploadDir: '/tmp/sft_uploads',
    workDir: '/tmp/sft_work'
);

$server->useJobRegistry($registry)->start();
```

### 3. Usar el Cliente

```php
use Tabula17\Satelles\Traditio\Client\FileTransferClient;
use Tabula17\Satelles\Traditio\Client\FileTransferClientConfig;
use function Swoole\Coroutine\run;

run(function () {
    $client = new FileTransferClient(new FileTransferClientConfig(host: '127.0.0.1', port: 9501));
    $client->connect();

    $job = new MyJob(
        params: ['format' => 'pdf'],
        inputFiles: ['/path/local/file.odt'],
        mode: ProcessJobMode::SYNC
    );

    $result = $client->submitJob($job, '/path/local/result.pdf');
    
    if ($result->success) {
        echo "Resultado guardado en: " . $result->outputFile;
    }

    $client->disconnect();
});
```

Para usar el cliente fuera de una corrutina, selecciona el socket bloqueante:

```php
$client = new FileTransferClient(new FileTransferClientConfig(
    host: '127.0.0.1',
    port: 9501,
    async: false,
));
$client->connect();
try {
    $result = $client->submitJob($job, '/path/local/result.pdf');
} finally {
    $client->disconnect();
}
```

### Conexión segura (TLS/mTLS)

El protocolo de frames no cambia: Swoole negocia TLS antes de que se envíe la primera trama. No hace falta HTTP ni una capa de autenticación aplicación.
Para **mTLS** (servidor y cliente se identifican mutuamente) basta con certificados y una CA:

```php
use Tabula17\Satelles\Utilis\Config\TCPSSLConfig;
use Tabula17\Satelles\Utilis\Config\TCPServerConfig;

$tcp = new TCPServerConfig(
    host: '0.0.0.0',
    port: 9501,
    ssl: TCPSSLConfig::fromArray([
        'ssl_cert_file' => '/etc/sft/server.crt',
        'ssl_key_file'  => '/etc/sft/server.key',
        'ssl_client_cert_file' => '/etc/sft/ca.crt', // CA que firma los clientes
        'ssl_verify_peer' => true,
    ]),
);

$server = new FileTransferServer($tcp, '/tmp/sft_uploads', '/tmp/sft_work');
$server->start();
```

```php
$client = new FileTransferClient(new FileTransferClientConfig(
    host: 'sft.internal',
    port: 9501,
    tls: [
        'caFile' => '/etc/sft/ca.crt',
        'certFile' => '/etc/sft/client-a.crt',
        'keyFile' => '/etc/sft/client-a.key',
        'hostName' => 'sft.internal', // debe coincidir con el SAN del certificado del servidor
    ],
));
$client->connect();
```

Si solo querés cifrado y verificar el servidor, omití `ssl_client_cert_file`/`ssl_verify_peer` en el servidor y `certFile`/`keyFile` en el cliente. Para certificados autofirmados en desarrollo, agregá `'ssl_allow_self_signed' => true` en ambos extremos; no lo uses en producción.

`ssl_client_cert_file` es la **ruta al CA** dentro de `TCPSSLConfig` (también se acepta en `options` por compatibilidad). Si falta y `ssl_verify_peer` está activo, el servidor falla temprano con un mensaje claro en lugar de arrancar en claro.

El modo de socket es independiente de `ProcessJobMode`: un job `ASYNC` también puede enviarse con el cliente bloqueante. Por defecto se sigue usando el cliente de corrutinas (`async: true`). La firma anterior con argumentos `host:`, `port:`, `timeout:`, `blocking:`, etc. se mantiene como compatibilidad.

TLS se aplica solo a listeners TCP. Los listeners UNIX agregados con `listen($socketPath, 0, SWOOLE_UNIX_STREAM)` permanecen en claro y el cliente tampoco negocia TLS aunque tenga certificados configurados.

### Procesar archivos existentes en el servidor

Habilita un directorio dedicado de archivos de entrada al construir el servidor:

```php
$server = new FileTransferServer($tcp, serverInputDir: '/srv/templates');
```

El cliente indica rutas relativas a ese directorio en `serverInputFiles`; no se suben archivos:

```php
$job = new MyJob(
    params: ['format' => 'pdf'],
    serverInputFiles: ['informes/plantilla.odt'],
    mode: ProcessJobMode::SYNC
);
$result = $client->submitJob($job, '/path/local/result.pdf');
```

El handler recibe las rutas resueltas en `$job->inputFiles`. Se pueden combinar con `inputFiles` locales: primero se entregan los archivos del servidor y después los subidos. Solo se permiten archivos legibles dentro del directorio configurado, incluidos los destinos de enlaces simbólicos. Mantén ese directorio protegido contra modificaciones no confiables y ten en cuenta que debe seguir disponible hasta que termine el job.

Para procesar en cola usa `ProcessJobMode::ASYNC`, consulta `jobStatus($job->jobId)` y, cuando esté `completed`, descarga con `fetchJobResult($job->jobId, '/path/local/result.pdf')`. Ambos extremos deben actualizarse para usar `serverInputFiles`.

## Scripts y Comandos

- **Ejemplos**: Puedes ver un ejemplo funcional completo en `examples/example.php`.
  - Servidor: `php examples/example.php server`
  - Cliente: `php examples/example.php client archivo.odt salida.pdf`

## Estructura del Proyecto

```text
src/
  Client/     # Implementación del cliente TCP
  Server/     # Implementación del servidor TCP (basado en Swoole)
  Job/        # Definiciones de trabajos, handlers y registro
  Protocol/   # Definición de paquetes y comunicación
  Transfer/   # Lógica de transferencia de archivos por trozos (chunks)
  Exception/  # Excepciones específicas
examples/     # Ejemplos de uso
```

## Variables de Entorno

- No se requieren variables de entorno específicas para el funcionamiento básico, pero se recomienda configurar los directorios de trabajo y subida adecuadamente en la instanciación del servidor.

## Tests

- [TODO] Configurar y ejecutar tests.
- Actualmente, `phpunit` está listado en `require-dev`, pero la estructura de tests debe ser completada.
- Para ejecutar (cuando estén disponibles): `./vendor/bin/phpunit`

## Licencia

Este proyecto está bajo la Licencia MIT. Ver el archivo [LICENSE](LICENSE) para más detalles (si existe, o consultar `composer.json`).
