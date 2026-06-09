using RBApp.services.rmq_services;

const string key = "clean-code-queue";
await using IRmqService rmqService = new RmqService("localhost");



await rmqService.StartConsumingAsync<string>(key, async (message) =>
{
    Console.WriteLine($"[Consumer] Получено сообщение: {message}");
    await Task.CompletedTask; // Имитация асинхронной работы (запись в БД и т.д.)
});



for (int i = 1; i <= 10; i++)
{
    await rmqService.PublishAsync(key, $"SMS({i})");
    Console.WriteLine("отправлено");
    Thread.Sleep(1000);
}

Console.ReadLine();