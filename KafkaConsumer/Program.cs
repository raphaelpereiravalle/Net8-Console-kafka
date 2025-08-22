
using Confluent.Kafka;

class Program
{
    static void Main()
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = "localhost:29092",
            GroupId = "grupo-consumidores",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe("minha-aplicacao");

        Console.WriteLine("Consumidor iniciado. Pressione Ctrl+C para sair.");

        var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) => {
            e.Cancel = true;
            cts.Cancel();
        };

        try
        {
            while (!cts.IsCancellationRequested)
            {
                // Timeout de 100ms
                var consumeResult = consumer.Consume(cts.Token);

                // Processa a mensagem se uma foi recebida
                if (consumeResult != null)
                {
                    Console.WriteLine($"Mensagem recebida: {consumeResult.Message.Value} [partição {consumeResult.Partition}]");
                }
            }
        }
        catch (OperationCanceledException)
        {
            // O loop foi cancelado por Ctrl+C
            Console.WriteLine("\nDesligando consumidor...");
        }
        catch (Exception ex)
        {
            // Captura qualquer outra exceção
            Console.WriteLine($"Ocorreu um erro: {ex.Message}");
        }
        finally
        {
            consumer.Close();
        }
    }
}