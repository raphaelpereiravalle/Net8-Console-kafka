using Confluent.Kafka;

class Program
{
  static async Task Main()
  {
    // 1. Configuração do Produtor
    var config = new ProducerConfig
    {
      BootstrapServers = "localhost:29092",
      // Permite uma entrega mais rápida e reordenamento se a primeira tentativa falhar.
      Acks = Acks.None
    };

    // 2. Construção do Produtor com tratamento de eventos
    using var producer = new ProducerBuilder<Null, string>(config)
        .SetErrorHandler((_, e) => Console.WriteLine($"Erro no Produtor: {e.Reason}"))
        .SetLogHandler((_, log) => Console.WriteLine($"Log: {log.Message}"))
        .Build();

    // 3. Loop de produção de mensagens
    Console.WriteLine("Produtor iniciado. Digite mensagens para enviar ao Kafka (ou 'sair' para encerrar):");

    string? line;
    while ((line = Console.ReadLine()) != null)
    {
      if (line.ToLower() == "sair") break;

      try
      {
        var deliveryResult = await producer.ProduceAsync("minha-aplicacao",
            new Message<Null, string> { Value = line });

        // Confirma o sucesso da entrega
        Console.WriteLine($"Mensagem enviada para a partição {deliveryResult.Partition} no offset {deliveryResult.Offset}");
      }
      catch (ProduceException<Null, string> e)
      {
        // Trata exceções específicas da produção
        Console.WriteLine($"Falha na entrega: {e.Error.Reason}");
      }
    }

    // 4. Espera pelas entregas pendentes
    // Garante que todas as mensagens em buffer sejam enviadas antes de fechar.
    producer.Flush(TimeSpan.FromSeconds(10));
  }
}
