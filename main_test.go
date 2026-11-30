package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Los tests usan un MongoDB y un RabbitMQ reales, en contenedores que se crean
// para esta corrida y se borran al terminar (Testcontainers). Necesitan Docker.
var (
	mongoClient *mongo.Client
	rabbitURL   string
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	mongoC, err := mongodb.Run(ctx, "mongo:8")
	if err != nil {
		log.Fatalf("levantando MongoDB: %v", err)
	}
	rabbitC, err := rabbitmq.Run(ctx, "rabbitmq:4-management")
	if err != nil {
		log.Fatalf("levantando RabbitMQ: %v", err)
	}

	uri, err := mongoC.ConnectionString(ctx)
	if err != nil {
		log.Fatal(err)
	}
	mongoClient, err = mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		log.Fatal(err)
	}
	rabbitURL, err = rabbitC.AmqpURL(ctx)
	if err != nil {
		log.Fatal(err)
	}

	code := m.Run()

	_ = mongoClient.Disconnect(ctx)
	_ = testcontainers.TerminateContainer(mongoC)
	_ = testcontainers.TerminateContainer(rabbitC)
	os.Exit(code)
}

// newTestStore usa una base de datos nueva por test, así no se pisan los datos.
func newTestStore(t *testing.T) *Store {
	t.Helper()
	db := mongoClient.Database(fmt.Sprintf("balances_test_%d", time.Now().UnixNano()))
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	return NewStore(db)
}

// rabbitChannel abre un canal para leer o publicar mensajes desde el test.
func rabbitChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := declareTopology(ch); err != nil {
		t.Fatal(err)
	}
	return ch
}

// waitFor reintenta check hasta que sea verdadero o pasen 10 segundos.
func waitFor(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no se cumplió a tiempo: %s", what)
}

func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}
