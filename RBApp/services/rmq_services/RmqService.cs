using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace RBApp.services.rmq_services;

public class RmqService : IRmqService
{
    private readonly ConnectionFactory _factory;
    private IConnection? _connection;
    private IChannel? _channel;
    private bool _isDisposed;

    public RmqService(string hostName = "localhost")
    {
        _factory = new ConnectionFactory { HostName = hostName };
    }

    private async Task InitializeAsync()
    {
        if (_channel is not null) return;

        _connection = await _factory.CreateConnectionAsync();
        _channel = await _connection.CreateChannelAsync();
    }

    private async Task EnsureQueueDeclaredAsync(string key)
    {
        await InitializeAsync();
        
        // Объявляем очередь (безопасно вызывать повторно)
        await _channel!.QueueDeclareAsync(
            queue: key,
            durable: false,
            exclusive: false,
            autoDelete: false,
            arguments: null
        );
    }

    public async Task PublishAsync<T>(string key, T message)
    {
        await EnsureQueueDeclaredAsync(key);

        var json = JsonSerializer.Serialize(message);
        var body = Encoding.UTF8.GetBytes(json);

        await _channel!.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: key,
            body: body
        );
    }

    public async Task StartConsumingAsync<T>(string key, Func<T, Task> onMessageReceived)
    {
        await EnsureQueueDeclaredAsync(key);

        var consumer = new AsyncEventingBasicConsumer(_channel!);

        consumer.ReceivedAsync += async (model, ea) =>
        {
            try
            {
                var body = ea.Body.ToArray();
                var json = Encoding.UTF8.GetString(body);
                
                var message = JsonSerializer.Deserialize<T>(json);

                if (message is not null) await onMessageReceived(message);

                // Подтверждаем успешную обработку
                await _channel!.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Errors : {ex.Message}");
            }
        };

        await _channel!.BasicConsumeAsync(
            queue: key,
            autoAck: false,
            consumer: consumer
        );
    }

    public async ValueTask DisposeAsync()
    {
        if (_isDisposed) return;

        if (_channel is not null) await _channel.DisposeAsync();
        if (_connection is not null) await _connection.DisposeAsync();

        _isDisposed = true;
    }
}
