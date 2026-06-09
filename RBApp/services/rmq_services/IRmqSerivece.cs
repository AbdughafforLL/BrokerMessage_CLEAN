namespace RBApp.services.rmq_services;

public interface IRmqService : IAsyncDisposable
{
    Task PublishAsync<T>(string key, T message);
    Task StartConsumingAsync<T>(string key, Func<T, Task> onMessageReceived);
}
