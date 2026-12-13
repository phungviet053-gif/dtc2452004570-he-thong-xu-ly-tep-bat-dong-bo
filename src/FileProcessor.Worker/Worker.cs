using System.IO.Compression;
using System.Text.Json;
using FileProcessor.Shared;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace FileProcessor.Worker;

public class Worker(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<Worker> logger) : BackgroundService
{
    private readonly string hostName = configuration["RabbitMQ:HostName"] ?? "localhost";
    private readonly int port = configuration.GetValue<int?>("RabbitMQ:Port") ?? 5672;
    private readonly string userName = configuration["RabbitMQ:UserName"] ?? "guest";
    private readonly string password = configuration["RabbitMQ:Password"] ?? "guest";
    private readonly string queueName = configuration["RabbitMQ:QueueName"] ?? "file-jobs";
    private readonly string outputPath = Path.GetFullPath(configuration["Storage:OutputPath"] ?? "storage/outputs");

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = hostName,
            Port = port,
            UserName = userName,
            Password = password
        };

        await using var connection = await factory.CreateConnectionAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: stoppingToken);
        await channel.BasicQosAsync(
            prefetchSize: 0,
            prefetchCount: 1,
            global: false,
            cancellationToken: stoppingToken);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, eventArgs) =>
            await HandleMessageAsync(channel, eventArgs, stoppingToken);

        await channel.BasicConsumeAsync(
            queue: queueName,
            autoAck: false,
            consumer: consumer,
            cancellationToken: stoppingToken);

        logger.LogInformation("Worker is listening on RabbitMQ queue {QueueName}", queueName);
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogInformation("Worker is stopping");
        }
    }

    private async Task HandleMessageAsync(
        IChannel channel,
        BasicDeliverEventArgs eventArgs,
        CancellationToken stoppingToken)
    {
        JobMessage? message;
        try
        {
            message = JsonSerializer.Deserialize<JobMessage>(eventArgs.Body.Span);
        }
        catch (JsonException exception)
        {
            logger.LogError(exception, "Rejecting invalid job message {DeliveryTag}", eventArgs.DeliveryTag);
            await SettleMessageAsync(channel, eventArgs.DeliveryTag, requeue: false);
            return;
        }

        if (message is null || message.JobId == Guid.Empty || message.FileId == Guid.Empty)
        {
            logger.LogError("Rejecting empty or incomplete job message {DeliveryTag}", eventArgs.DeliveryTag);
            await SettleMessageAsync(channel, eventArgs.DeliveryTag, requeue: false);
            return;
        }

        try
        {
            await ProcessJobAsync(message, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogInformation("Job {JobId} was interrupted during worker shutdown", message.JobId);
            return;
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Unable to process job {JobId}; the message will be requeued", message.JobId);
            await SettleMessageAsync(channel, eventArgs.DeliveryTag, requeue: true);
            return;
        }

        try
        {
            await channel.BasicAckAsync(
                eventArgs.DeliveryTag,
                multiple: false,
                cancellationToken: CancellationToken.None);
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Unable to acknowledge job {JobId}", message.JobId);
        }
    }

    private async Task ProcessJobAsync(JobMessage message, CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        var job = await db.Jobs.FirstOrDefaultAsync(candidate => candidate.Id == message.JobId, cancellationToken);

        if (job is null)
        {
            logger.LogWarning("Acknowledging message for unknown job {JobId}", message.JobId);
            return;
        }

        if (job.Status is JobStatus.Completed or JobStatus.Failed)
        {
            logger.LogInformation("Acknowledging already-finished job {JobId} ({Status})", job.Id, job.Status);
            return;
        }

        job.Status = JobStatus.Processing;
        job.ErrorMessage = null;
        job.UpdatedAt = DateTime.UtcNow;
        await db.SaveChangesAsync(cancellationToken);

        logger.LogInformation("Started processing job {JobId} for file {FileId}", job.Id, job.FileId);

        try
        {
            if (!string.Equals(job.Operation, "zip", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException($"Unsupported operation '{job.Operation}'.");
            }

            var file = await db.Files.FirstOrDefaultAsync(
                candidate => candidate.Id == job.FileId,
                cancellationToken);
            if (file is null)
            {
                throw new FileNotFoundException($"File record {job.FileId} was not found.");
            }

            if (!File.Exists(file.StoragePath))
            {
                throw new FileNotFoundException($"Source file was not found at '{file.StoragePath}'.");
            }

            Directory.CreateDirectory(outputPath);
            var resultPath = Path.Combine(outputPath, $"{job.Id:N}.zip");
            var temporaryPath = $"{resultPath}.{Guid.NewGuid():N}.tmp";

            try
            {
                using (var archive = ZipFile.Open(temporaryPath, ZipArchiveMode.Create))
                {
                    archive.CreateEntryFromFile(file.StoragePath, Path.GetFileName(file.OriginalName));
                }

                File.Move(temporaryPath, resultPath, overwrite: true);
            }
            catch
            {
                if (File.Exists(temporaryPath))
                {
                    File.Delete(temporaryPath);
                }

                throw;
            }

            job.Status = JobStatus.Completed;
            job.ResultPath = resultPath;
            job.ErrorMessage = null;
            job.UpdatedAt = DateTime.UtcNow;
            await db.SaveChangesAsync(cancellationToken);

            logger.LogInformation("Completed job {JobId}; archive created at {ResultPath}", job.Id, resultPath);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            job.Status = JobStatus.Failed;
            job.ErrorMessage = exception.Message;
            job.UpdatedAt = DateTime.UtcNow;
            await db.SaveChangesAsync(cancellationToken);

            logger.LogError(exception, "Job {JobId} failed", job.Id);
        }
    }

    private async Task SettleMessageAsync(IChannel channel, ulong deliveryTag, bool requeue)
    {
        try
        {
            await channel.BasicNackAsync(
                deliveryTag,
                multiple: false,
                requeue: requeue,
                cancellationToken: CancellationToken.None);
        }
        catch (Exception exception)
        {
            logger.LogError(
                exception,
                "Unable to negatively acknowledge RabbitMQ delivery {DeliveryTag}",
                deliveryTag);
        }
    }
}
