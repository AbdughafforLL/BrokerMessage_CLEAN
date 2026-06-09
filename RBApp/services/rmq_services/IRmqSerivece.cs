namespace RBApp.services.rmq_services;

public interface IRmqService : IAsyncDisposable
{
    Task PublishAsync<T>(string queueName, T message);
    Task StartConsumingAsync<T>(string queueName, Func<T, Task> onMessageReceived);
}
