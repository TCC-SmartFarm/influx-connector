# InfluxDB Connector (Go)

### Descrição
Este serviço é o componente de persistência temporal da **Mauá SmartFarm**. Ele atua como um consumidor do barramento de eventos (**RabbitMQ**), transformando payloads JSON em pontos de dados otimizados para o **InfluxDB Cloud**.

### Bibliotecas e Justificativa
- **`influxdb-client-go/v2`**: Driver oficial que suporta escrita otimizada e gerenciamento de lotes (batching), essencial para reduzir o número de requisições HTTP para a nuvem.
- **`amqp091-go`**: Garante a comunicação estável com o RabbitMQ, permitindo o desacoplamento do sistema.

### Justificativa para o TCC (ODS 9 e 13)
Diferente de bancos NoSQL genéricos, o InfluxDB é uma base de dados de séries temporais. Isso permite que a plataforma execute **análises preditivas** e cálculos de média móvel com baixíssimo custo computacional, auxiliando o produtor no enfrentamento de mudanças climáticas extremas.

---

### Consumo da fila
- Consome a fila durável `fila_influx`, ligada à `telemetria_exchange` pelo binding `device.#` (ver [barramento-de-eventos](https://github.com/TCC-SmartFarm/barramento-de-eventos)).
- **Confirmação manual (ack):** a mensagem só sai da fila depois de gravada no InfluxDB. Uma falha de escrita é tentada de novo até 3 vezes, com espera crescente, antes de a mensagem ser descartada.
- Mensagens com JSON inválido ou sem nenhuma medição são descartadas.
- Se o RabbitMQ ainda não estiver no ar, o serviço tenta reconectar.

### Estrutura dos dados no InfluxDB

| Elemento | Valor |
| --- | --- |
| Measurement | `telemetria` |
| Tags (indexadas, usadas nos filtros) | `userId`, `devEUI`, `devAddr`, `deviceType`, `applicationId`, `name` |
| Fields (valores medidos) | `air_temperature`, `air_humidity`, `soil_moisture`, `luminosity`, `battery`, `validity` |
| Horário do ponto | `timestamp` da leitura, já resolvido pelo [mqtt-sub](https://github.com/TCC-SmartFarm/mqtt-sub) |

As tags `userId` e `devEUI` são as que o [api-service](https://github.com/TCC-SmartFarm/api-service) usa para buscar o histórico de um sensor.
