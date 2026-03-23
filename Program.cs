using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using FluentFTP;

namespace SrvBAGFileUpLoad
{
    public class Program
    {
        public static void Main(string[] args)
        {
            CreateHostBuilder(args).Build().Run();
        }

        public static IHostBuilder CreateHostBuilder(string[] args) =>
            Host.CreateDefaultBuilder(args)
                .ConfigureServices((hostContext, services) =>
                {
                    services.AddHostedService<SrvBAGFileUpLoad>();
                })
                .UseWindowsService();
    }

    public class SrvBAGFileUpLoad : IHostedService, IDisposable
    {
        private readonly ILogger<SrvBAGFileUpLoad> _logger;
        private readonly IConfiguration _configuration;
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();
        private static readonly ConcurrentQueue<Archivo> ChangesQueue = new ConcurrentQueue<Archivo>();

        private FileSystemWatcher _watcher;
        private Task _backgroundTask;

        public SrvBAGFileUpLoad(ILogger<SrvBAGFileUpLoad> logger, IConfiguration configuration)
        {
            _logger = logger;
            _configuration = configuration;
        }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("Servicio de Windows iniciado a las {time}", DateTime.Now);

            ConfigureFileSystemWatcher();

            // Iniciamos el proceso de fondo de forma asíncrona
            _backgroundTask = DoProccessFiles(_cts.Token);

            return Task.CompletedTask;
        }

        private void ConfigureFileSystemWatcher()
        {
            string dirName = _configuration.GetValue<string>("DirectorioExpediente");

            if (!Directory.Exists(dirName))
            {
                _logger.LogError("El directorio configurado no existe: {dir}", dirName);
                return;
            }

            _watcher = new FileSystemWatcher
            {
                Path = dirName,
                NotifyFilter = NotifyFilters.FileName | NotifyFilters.LastWrite,
                EnableRaisingEvents = true
            };

            _watcher.Filters.Add("*.rar");
            _watcher.Filters.Add("*.zip");
            _watcher.Filters.Add("*.RAR");
            _watcher.Filters.Add("*.ZIP");

            _watcher.Created += OnChanged;
            _watcher.Changed += OnChanged;
        }

        private void OnChanged(object source, FileSystemEventArgs e)
        {
            if (e.Name != null)
            {
                // Encolar para procesamiento seguro entre hilos
                ChangesQueue.Enqueue(new Archivo
                {
                    Nombre = e.Name,
                    RutaCompleta = e.FullPath
                });
            }
        }

        private async Task DoProccessFiles(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                if (ChangesQueue.TryDequeue(out Archivo archivo))
                {
                    try
                    {
                        // 1. Verificar si el archivo está listo (no bloqueado por otro proceso)
                        if (await IsFileReady(archivo.RutaCompleta))
                        {
                            _logger.LogInformation("{string} Procesando: {file}", DateTime.Now.ToString(),archivo.Nombre);

                            // 2. Intentar subida FTP con reintentos
                            bool exito = await SubirConFluent(
                                _configuration["FtpServer"],
                                _configuration["FtpUser"],
                                _configuration["FtpPass"],
                                archivo.RutaCompleta);

                            // 3. Si tuvo éxito, mover a carpeta de Procesados
                            if (exito)
                            {
                                MoverAProcesados(archivo.RutaCompleta);
                            }
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error crítico procesando el archivo {file}", archivo.Nombre);
                    }
                }

                await Task.Delay(2000, token); // Pausa para no saturar el CPU
            }
        }

        private async Task<bool> IsFileReady(string path)
        {
            if (!File.Exists(path)) return false;

            for (int i = 0; i < 5; i++)
            {
                try
                {
                    using (var stream = File.Open(path, FileMode.Open, FileAccess.Read, FileShare.None))
                    {
                        return true;
                    }
                }
                catch (IOException)
                {
                    _logger.LogInformation("Esperando a que el archivo {file} se libere...", Path.GetFileName(path));
                    await Task.Delay(1000);
                }
            }
            return false;
        }

        public async Task<bool> SubirConFluent(string servidor, string usuario, string password, string rutaLocal)
        {
            int maxRetries = 3;
            _logger.LogInformation("{string} ¡Inicia Subida por FTP del archivo: {file}!", DateTime.Now.ToString(), Path.GetFileName(rutaLocal));
            for (int i = 1; i <= maxRetries; i++)
            {
                // Uso de AsyncFtpClient para compatibilidad con FluentFTP moderna
                using (var client = new AsyncFtpClient(servidor, usuario, password))
                {
                    try
                    {
                        await client.Connect();
                        var status = await client.UploadFile(rutaLocal, $"/remoto/{Path.GetFileName(rutaLocal)}");

                        if (status == FtpStatus.Success)
                        {
                            _logger.LogInformation("{string} ¡Subida exitosa: {file}!", DateTime.Now.ToString(), Path.GetFileName(rutaLocal));
                            return true;
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogWarning("Intento {i} fallido para {file}: {msg}", i, Path.GetFileName(rutaLocal), ex.Message);
                    }
                    finally
                    {
                        if (client.IsConnected) await client.Disconnect();
                    }
                }
                if (i < maxRetries) await Task.Delay(2000 * i);
            }
            return false;
        }

        private void MoverAProcesados(string rutaOrigen)
        {
            try
            {
                string carpetaProcesados = Path.Combine(Path.GetDirectoryName(rutaOrigen), "Procesados");
                if (!Directory.Exists(carpetaProcesados)) Directory.CreateDirectory(carpetaProcesados);

                string nombreArchivo = Path.GetFileName(rutaOrigen);
                string rutaDestino = Path.Combine(carpetaProcesados, nombreArchivo);

                if (File.Exists(rutaDestino))
                {
                    string timestamp = DateTime.Now.ToString("yyyyMMddHHmmss");
                    rutaDestino = Path.Combine(carpetaProcesados, $"{timestamp}_{nombreArchivo}");
                }

                File.Move(rutaOrigen, rutaDestino);
                _logger.LogInformation("{string} Archivo movido a Procesados: {file}", DateTime.Now.ToString(), nombreArchivo);
            }
            catch (Exception ex)
            {
                _logger.LogError("No se pudo mover el archivo: {msg}", ex.Message);
            }
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            _logger.LogInformation("Deteniendo servicio...");
            _cts.Cancel();
            return Task.CompletedTask;
        }

        public void Dispose()
        {
            _watcher?.Dispose();
            _cts?.Dispose();
        }
    }
}