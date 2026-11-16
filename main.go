package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Estrutura esperada do JSON vindo do mqtt-sub
type CustomPayload struct {
	UserId        string      `json:"userId"`
	ApplicationId string      `json:"applicationId"`
	DeviceType    string      `json:"deviceType"`
	DevAddr       string      `json:"devAddr"`
	DevEUI        string      `json:"devEUI"`
	Name          string      `json:"name"`
	Payload       interface{} `json:"payload"`
}

const (
	queueName    = "fila_influx"
	exchangeName = "telemetria_exchange"
	routingKey   = "device.#"
	writeRetries = 3
)

func main() {
	influxURL := os.Getenv("INFLUX_URL")
	token := os.Getenv("INFLUX_TOKEN")
	org := os.Getenv("INFLUX_ORG")
	bucket := os.Getenv("INFLUX_BUCKET")
	rabbitURL := os.Getenv("RABBIT_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://admin:admin@barramento-de-eventos:5672/"
	}

	// Inicializa Cliente InfluxDB Cloud
	client := influxdb2.NewClient(influxURL, token)
	writeAPI := client.WriteAPIBlocking(org, bucket)
	defer client.Close()

	// Conexão RabbitMQ (com novas tentativas enquanto o broker sobe)
	var conn *amqp.Connection
	var err error
	for i := 1; i <= 10; i++ {
		conn, err = amqp.Dial(rabbitURL)
		if err == nil {
			break
		}
		log.Printf("Aguardando RabbitMQ (%d/10): %v", i, err)
		time.Sleep(5 * time.Second)
	}
	if err != nil {
		log.Fatal("Falha ao conectar no RabbitMQ:", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal("Falha ao abrir canal:", err)
	}
	defer ch.Close()

	// Declara exchange, fila e bind (idempotente). Antes, se o config-rabbit ainda
	// não tivesse rodado, o Consume falhava, o erro era ignorado e o serviço ficava
	// parado para sempre sem gravar nada.
	if err := ch.ExchangeDeclare(exchangeName, "topic", true, false, false, false, nil); err != nil {
		log.Fatalf("Erro ao declarar exchange: %v", err)
	}
	if _, err := ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		log.Fatalf("Erro ao declarar fila %s: %v", queueName, err)
	}
	if err := ch.QueueBind(queueName, routingKey, exchangeName, false, nil); err != nil {
		log.Fatalf("Erro no bind da fila %s: %v", queueName, err)
	}
	if err := ch.Qos(10, 0, false); err != nil {
		log.Fatalf("Erro ao configurar prefetch: %v", err)
	}

	// autoAck=false: a mensagem só sai da fila depois de gravada no Influx.
	// Com autoAck=true, qualquer falha de escrita perdia a leitura (ela ficava no
	// Redis mas não no Influx -> APIs divergentes).
	msgs, err := ch.Consume(queueName, "influx-connector", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("Erro ao consumir %s: %v", queueName, err)
	}

	fmt.Println("Conectado! Aguardando dados para o InfluxDB Cloud...")

	for d := range msgs {
		var data CustomPayload
		if err := json.Unmarshal(d.Body, &data); err != nil {
			log.Printf("Erro ao decodificar JSON (descartada): %v", err)
			_ = d.Nack(false, false)
			continue
		}

		fields := map[string]interface{}{}

		switch payload := data.Payload.(type) {
		case map[string]interface{}:
			for k, v := range payload {
				fields[k] = v
			}
		case string:
			var parsed map[string]interface{}
			if err := json.Unmarshal([]byte(payload), &parsed); err == nil {
				for k, v := range parsed {
					fields[k] = v
				}
			} else {
				fields["value"] = payload
			}
		default:
			fields["value"] = payload
		}

		// O timestamp já vem resolvido pelo mqtt-sub (do sensor, ou de recepção se o sensor não estiver configurado).
		timestamp := time.Now().Unix()
		if ts, ok := fields["timestamp"].(float64); ok && ts > 0 {
			timestamp = int64(ts)
		}
		delete(fields, "timestamp")
		delete(fields, "devEUI") // evita conflito com a Tag

		if len(fields) == 0 {
			log.Printf("Mensagem sem campos de medição (descartada): %s", string(d.Body))
			_ = d.Nack(false, false)
			continue
		}

		p := influxdb2.NewPoint(
			"telemetria",
			map[string]string{
				"userId":        data.UserId,
				"devAddr":       data.DevAddr,
				"deviceType":    data.DeviceType,
				"applicationId": data.ApplicationId,
				"devEUI":        data.DevEUI,
				"name":          data.Name,
			},
			fields,
			time.Unix(timestamp, 0),
		)

		var writeErr error
		for attempt := 1; attempt <= writeRetries; attempt++ {
			if writeErr = writeAPI.WritePoint(context.Background(), p); writeErr == nil {
				break
			}
			log.Printf("Erro ao gravar no InfluxDB (tentativa %d/%d): %v", attempt, writeRetries, writeErr)
			time.Sleep(time.Duration(attempt) * 2 * time.Second)
		}
		if writeErr != nil {
			_ = d.Nack(false, false)
			continue
		}
		_ = d.Ack(false)

		log.Printf("Gravado | timestamp: %d | userId: %s | devEUI: %s | Fields: %v", timestamp, data.UserId, data.DevEUI, fields)
	}

	// Canal fechado (RabbitMQ caiu): sai com erro para o Docker reiniciar.
	log.Fatal("Canal do RabbitMQ fechado; encerrando para reinício")
}
