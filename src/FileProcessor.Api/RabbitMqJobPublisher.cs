using System.Text.Json;
using FileProcessor.Shared;
using RabbitMQ.Client;

namespace FileProcessor.Api;

internal interface IJobPublisher
{
    Task PublishAsync(JobMessage message, CancellationToken cancellationToken);
}

internal sealed class RabbitMqJobPublisher(
    string hostName,
    int port,
    string userName,
    string password,
    string queueName) : IJobPublisher
{
    public async Task PublishAsync(JobMessage message, CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = hostName,
            Port = port,
            UserName = userName,
            Password = password
        };

        await using var connection = await factory.CreateConnectionAsync(cancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

        await channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        var body = JsonSerializer.SerializeToUtf8Bytes(message);
        var properties = new BasicProperties { Persistent = true };
        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: queueName,
            mandatory: false,
            basicProperties: properties,
            body: body,
            cancellationToken: cancellationToken);
    }
}
