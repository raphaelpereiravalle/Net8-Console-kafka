# Exemplo Kafka + .NET + Docker

Este projeto demonstra como subir um ambiente **Apache Kafka** com Docker e rodar um **Producer** e um **Consumer** em .NET.

---

## 🔧 Tecnologias

- .NET 8
- Apache Kafka

## 🚀 Instalação e subir o ambiente Kafka

```bash
git clone https://github.com/raphaelpereiravalle/Net8-Console-kafka.git
cd seu-repo
docker-compose up -d
```

## Criar um tópico

```bash
docker exec -it kafka kafka-topics --bootstrap-server kafka:9092 \
 --create --topic meu-topico --partitions 2 --replication-factor 1
```

# Rodar os projetos .NET

## Consumidor

```bash
dotnet run --project KafkaConsumer
```

## Produtor (em outro terminal)

```bash
dotnet run --project KafkaProducer
```
