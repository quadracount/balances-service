package main

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func expenseEvent(eventID string, amount int64, shares string) []byte {
	return []byte(`{"event_id":"` + eventID + `","type":"gasto.creado","group_id":"g-depto",
		"data":{"expense_id":"e-1","amount":` + jsonInt(amount) + `,"paid_by":"u-martin","shares":` + shares + `}}`)
}

func jsonInt(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

const demoShares = `[{"user_id":"u-martin","amount":12500},{"user_id":"u-camila","amount":12500},
	{"user_id":"u-sofia","amount":12500},{"user_id":"u-diego","amount":7500}]`

func TestProcessEvent(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	if err := processEvent(ctx, store, expenseEvent("ev-1", 45000, demoShares)); err != nil {
		t.Fatal(err)
	}
	got, _ := store.GroupBalances(ctx, "g-depto")
	if got["u-martin"] != 32500 || got["u-diego"] != -7500 {
		t.Fatalf("saldos inesperados: %v", got)
	}

	if err := processEvent(ctx, store, expenseEvent("ev-1", 45000, demoShares)); !errors.Is(err, ErrAlreadyProcessed) {
		t.Fatalf("un evento repetido debe dar ErrAlreadyProcessed: %v", err)
	}
	if err := processEvent(ctx, store, []byte(`{"event_id":"x","type":"pago.registrado","group_id":"g"}`)); err != nil {
		t.Fatalf("otros tipos de evento se ignoran: %v", err)
	}

	invalid := [][]byte{
		[]byte(`no es json`),
		[]byte(`{"type":"gasto.creado","group_id":"g"}`),                          // sin event_id
		[]byte(`{"event_id":"x","type":"gasto.creado","group_id":"g","data":1}`), // data con otra forma
		expenseEvent("ev-2", 45000, `[{"user_id":"u-martin","amount":1}]`),      // partes que no suman el total
	}
	for _, body := range invalid {
		if err := processEvent(ctx, store, body); !errors.Is(err, errInvalidEvent) {
			t.Fatalf("%s: esperaba errInvalidEvent, llegó %v", body, err)
		}
	}
}

// fakeAck registra qué respuesta se le dio a RabbitMQ por cada mensaje.
type fakeAck struct{ result string }

func (f *fakeAck) Ack(uint64, bool) error { f.result = "ack"; return nil }
func (f *fakeAck) Nack(_ uint64, _ bool, requeue bool) error {
	if requeue {
		f.result = "nack-requeue"
	} else {
		f.result = "nack-discard"
	}
	return nil
}
func (f *fakeAck) Reject(uint64, bool) error { f.result = "reject"; return nil }

func TestHandleDelivery(t *testing.T) {
	store := newTestStore(t)
	deliver := func(ctx context.Context, body []byte) string {
		ack := &fakeAck{}
		handleDelivery(ctx, store, amqp.Delivery{Acknowledger: ack, Body: body})
		return ack.result
	}
	ctx := context.Background()

	if got := deliver(ctx, expenseEvent("ev-h", 45000, demoShares)); got != "ack" {
		t.Fatalf("evento válido: %s", got)
	}
	if got := deliver(ctx, expenseEvent("ev-h", 45000, demoShares)); got != "ack" {
		t.Fatalf("evento repetido se confirma igual: %s", got)
	}
	if got := deliver(ctx, []byte(`basura`)); got != "nack-discard" {
		t.Fatalf("evento inválido se descarta: %s", got)
	}
	// Mongo sin responder: vuelve a la cola para reintentar
	if got := deliver(cancelledContext(), expenseEvent("ev-h2", 45000, demoShares)); got != "nack-requeue" {
		t.Fatalf("error de Mongo: %s", got)
	}
}

// De punta a punta: un gasto.creado publicado en RabbitMQ termina en los saldos.
func TestConsumeEventsActualizaLosSaldos(t *testing.T) {
	store := newTestStore(t)
	ch := rabbitChannel(t)
	if _, err := ch.QueuePurge(eventsQueue, false); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		ConsumeEvents(ctx, rabbitURL, store)
		close(done)
	}()

	err := ch.PublishWithContext(context.Background(), eventsExchange, expenseCreated, false, false,
		amqp.Publishing{ContentType: "application/json", Body: expenseEvent("ev-c", 45000, demoShares)})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "el gasto aplicado a los saldos", func() bool {
		got, err := store.GroupBalances(context.Background(), "g-depto")
		return err == nil && got["u-diego"] == -7500
	})

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ConsumeEvents no se detuvo al cancelar el contexto")
	}
}

func TestConsumeOnceSinRabbitMQ(t *testing.T) {
	if err := consumeOnce(context.Background(), "amqp://guest:guest@127.0.0.1:1/", nil); err == nil {
		t.Fatal("esperaba error de conexión")
	}
	// Con el contexto ya cancelado, ConsumeEvents termina después del primer intento
	ConsumeEvents(cancelledContext(), "amqp://guest:guest@127.0.0.1:1/", nil)
}

func TestPublisherEnviaElEvento(t *testing.T) {
	ch := rabbitChannel(t)
	if _, err := ch.QueuePurge("activity.events", false); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := NewPublisher(ctx, rabbitURL)

	if err := p.Publish("miembro.agregado", "g-depto", map[string]string{"user_id": "u-tomas", "name": "Tomás"}); err != nil {
		t.Fatal(err)
	}
	var ev outgoingEvent
	waitFor(t, "el evento publicado", func() bool {
		msg, ok, err := ch.Get("activity.events", true)
		return err == nil && ok && json.Unmarshal(msg.Body, &ev) == nil
	})
	if ev.Type != "miembro.agregado" || ev.GroupID != "g-depto" || ev.EventID == "" || ev.OccurredAt == "" {
		t.Fatalf("evento con el formato común incompleto: %+v", ev)
	}
}

func TestPublisherSinRabbitMQReintentaHastaQueSeCancela(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := &Publisher{url: "amqp://guest:guest@127.0.0.1:1/", pending: make(chan pendingEvent, 1)}
	done := make(chan struct{})
	go func() {
		p.run(ctx)
		close(done)
	}()
	if err := p.Publish("pago.registrado", "g", nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond) // primer intento fallido, ahora espera para reintentar
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("el publisher no se detuvo al cancelar el contexto")
	}
}

func TestPublishConDatosQueNoSonJSON(t *testing.T) {
	p := &Publisher{pending: make(chan pendingEvent, 1)}
	if err := p.Publish("x", "g", make(chan int)); err == nil {
		t.Fatal("esperaba error al serializar")
	}
}

func TestNewIDEsUUIDv4(t *testing.T) {
	uuid := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if id := newID(); !uuid.MatchString(id) {
		t.Fatalf("no es un UUID v4: %s", id)
	}
	if newID() == newID() {
		t.Fatal("dos ids iguales")
	}
}

func TestSleepCtx(t *testing.T) {
	if !sleepCtx(context.Background(), time.Millisecond) {
		t.Fatal("debía dormir y devolver true")
	}
	if sleepCtx(cancelledContext(), time.Hour) {
		t.Fatal("con el contexto cancelado debe devolver false de inmediato")
	}
}
