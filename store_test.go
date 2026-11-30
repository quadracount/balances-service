package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestApplyEventSumaUnaSolaVez(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	deltas := map[string]int64{"u-martin": 33750, "u-diego": -7500}
	if err := store.ApplyEvent(ctx, "ev-1", "g-depto", deltas); err != nil {
		t.Fatal(err)
	}
	// El mismo evento otra vez (RabbitMQ lo reentregó): no se vuelve a sumar
	if err := store.ApplyEvent(ctx, "ev-1", "g-depto", deltas); !errors.Is(err, ErrAlreadyProcessed) {
		t.Fatalf("esperaba ErrAlreadyProcessed, llegó %v", err)
	}

	got, err := store.GroupBalances(ctx, "g-depto")
	if err != nil {
		t.Fatal(err)
	}
	if got["u-martin"] != 33750 || got["u-diego"] != -7500 {
		t.Fatalf("saldos inesperados: %v", got)
	}
}

func TestApplyEventDeshaceElRegistroSiFallaElInc(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	// Un saldo que no es número hace fallar el $inc
	if _, err := store.balances.InsertOne(ctx, bson.M{"_id": "g-roto", "members": bson.M{"u-1": "texto"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.ApplyEvent(ctx, "ev-roto", "g-roto", map[string]int64{"u-1": 100}); err == nil {
		t.Fatal("esperaba un error del $inc")
	}
	// El event_id se borró, así que el reintento puede volver a aplicarlo
	n, err := store.processedEvents.CountDocuments(ctx, bson.M{"_id": "ev-roto"})
	if err != nil || n != 0 {
		t.Fatalf("el evento quedó registrado (n=%d, err=%v)", n, err)
	}
}

func TestApplyEventConContextoCancelado(t *testing.T) {
	store := newTestStore(t)
	if err := store.ApplyEvent(cancelledContext(), "ev-x", "g", map[string]int64{"u": 1}); err == nil {
		t.Fatal("esperaba error")
	}
}

func TestGroupBalances(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	got, err := store.GroupBalances(ctx, "g-sin-movimientos")
	if err != nil || len(got) != 0 {
		t.Fatalf("un grupo sin movimientos debe dar un mapa vacío: %v %v", got, err)
	}

	if _, err := store.balances.InsertOne(ctx, bson.M{"_id": "g-vacio"}); err != nil {
		t.Fatal(err)
	}
	got, err = store.GroupBalances(ctx, "g-vacio")
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("un documento sin members debe dar un mapa vacío: %v %v", got, err)
	}

	if _, err := store.GroupBalances(cancelledContext(), "g"); err == nil {
		t.Fatal("esperaba error con el contexto cancelado")
	}
}

func TestRecordPayment(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	p := Payment{ID: "p-1", GroupID: "g-depto", FromUserID: "u-diego", ToUserID: "u-martin", Amount: 10000, CreatedAt: time.Now().UTC()}
	deltas := map[string]int64{"u-diego": 10000, "u-martin": -10000}
	if err := store.RecordPayment(ctx, p, deltas); err != nil {
		t.Fatal(err)
	}
	got, _ := store.GroupBalances(ctx, "g-depto")
	if got["u-diego"] != 10000 || got["u-martin"] != -10000 {
		t.Fatalf("saldos inesperados: %v", got)
	}

	// Mismo id de pago: el InsertOne falla por clave duplicada
	if err := store.RecordPayment(ctx, p, deltas); err == nil {
		t.Fatal("esperaba error al repetir el id del pago")
	}
}

func TestRecordPaymentBorraElPagoSiFallanLosSaldos(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t)

	if _, err := store.balances.InsertOne(ctx, bson.M{"_id": "g-roto", "members": bson.M{"u-1": "texto"}}); err != nil {
		t.Fatal(err)
	}
	p := Payment{ID: "p-roto", GroupID: "g-roto", FromUserID: "u-1", ToUserID: "u-2", Amount: 500, CreatedAt: time.Now().UTC()}
	if err := store.RecordPayment(ctx, p, map[string]int64{"u-1": 500, "u-2": -500}); err == nil {
		t.Fatal("esperaba error")
	}
	n, _ := store.payments.CountDocuments(ctx, bson.M{"_id": "p-roto"})
	if n != 0 {
		t.Fatal("el pago debía borrarse")
	}
}
