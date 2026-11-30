package main

import (
	"context"
	"encoding/json"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/quadracount/balances-service/gen/balancespb"
)

func newTestServer(t *testing.T) (*server, *Store) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	store := newTestStore(t)
	return &server{store: store, publisher: NewPublisher(ctx, rabbitURL)}, store
}

func codeOf(err error) codes.Code {
	return status.Code(err)
}

// Saldos del grupo de la demo después de sus tres gastos (antes del pago de Diego)
func seedDepto(t *testing.T, store *Store) {
	t.Helper()
	deltas := map[string]int64{"u-martin": 2000, "u-camila": 1000, "u-sofia": -5000, "u-diego": 2000}
	if err := store.ApplyEvent(context.Background(), "ev-seed", "g-depto", deltas); err != nil {
		t.Fatal(err)
	}
}

func TestGetGroupBalancesOrdenadosPorUsuario(t *testing.T) {
	s, store := newTestServer(t)
	seedDepto(t, store)

	res, err := s.GetGroupBalances(context.Background(), &pb.GroupRequest{GroupId: "g-depto"})
	if err != nil {
		t.Fatal(err)
	}
	var users []string
	for _, b := range res.GetBalances() {
		users = append(users, b.GetUserId())
	}
	want := []string{"u-camila", "u-diego", "u-martin", "u-sofia"}
	for i := range want {
		if users[i] != want[i] {
			t.Fatalf("orden inesperado: %v", users)
		}
	}
}

func TestGetSettlementPlan(t *testing.T) {
	s, store := newTestServer(t)
	seedDepto(t, store)

	res, err := s.GetSettlementPlan(context.Background(), &pb.GroupRequest{GroupId: "g-depto"})
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, tr := range res.GetTransfers() {
		if tr.GetFromUserId() != "u-sofia" {
			t.Fatalf("solo Sofía debe pagar: %v", tr)
		}
		total += tr.GetAmount()
	}
	if total != 5000 {
		t.Fatalf("Sofía debe pagar 5000 en total, el plan suma %d", total)
	}
}

func TestGetMemberBalance(t *testing.T) {
	s, store := newTestServer(t)
	seedDepto(t, store)
	ctx := context.Background()

	res, err := s.GetMemberBalance(ctx, &pb.MemberBalanceRequest{GroupId: "g-depto", UserId: "u-sofia"})
	if err != nil || res.GetNet() != -5000 {
		t.Fatalf("saldo de Sofía: %v %v", res, err)
	}
	res, err = s.GetMemberBalance(ctx, &pb.MemberBalanceRequest{GroupId: "g-depto", UserId: "u-nuevo"})
	if err != nil || res.GetNet() != 0 {
		t.Fatalf("un miembro sin movimientos tiene saldo 0: %v %v", res, err)
	}
	if _, err := s.GetMemberBalance(ctx, &pb.MemberBalanceRequest{GroupId: "g-depto"}); codeOf(err) != codes.InvalidArgument {
		t.Fatalf("falta user_id: %v", err)
	}
	if _, err := s.GetMemberBalance(ctx, &pb.MemberBalanceRequest{UserId: "u"}); codeOf(err) != codes.InvalidArgument {
		t.Fatalf("falta group_id: %v", err)
	}
}

func TestLecturasSinGroupIdOConMongoCaido(t *testing.T) {
	s, _ := newTestServer(t)
	if _, err := s.GetGroupBalances(context.Background(), &pb.GroupRequest{}); codeOf(err) != codes.InvalidArgument {
		t.Fatalf("falta group_id: %v", err)
	}
	if _, err := s.GetSettlementPlan(context.Background(), &pb.GroupRequest{}); codeOf(err) != codes.InvalidArgument {
		t.Fatalf("falta group_id: %v", err)
	}
	if _, err := s.GetGroupBalances(cancelledContext(), &pb.GroupRequest{GroupId: "g"}); codeOf(err) != codes.Unavailable {
		t.Fatalf("con Mongo sin responder debe ser Unavailable: %v", err)
	}
	if _, err := s.GetMemberBalance(cancelledContext(), &pb.MemberBalanceRequest{GroupId: "g", UserId: "u"}); codeOf(err) != codes.Unavailable {
		t.Fatalf("con Mongo sin responder debe ser Unavailable: %v", err)
	}
}

func TestRegisterPaymentGuardaAplicaYPublica(t *testing.T) {
	s, store := newTestServer(t)
	seedDepto(t, store)
	ch := rabbitChannel(t)
	if _, err := ch.QueuePurge("activity.events", false); err != nil {
		t.Fatal(err)
	}

	res, err := s.RegisterPayment(context.Background(), &pb.RegisterPaymentRequest{
		GroupId: "g-depto", FromUserId: "u-sofia", ToUserId: "u-martin", Amount: 4000,
		FromName: "Sofía", // sin to_name: el evento usa el user_id
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetId() == "" || res.GetAmount() != 4000 || res.GetCreatedAt() == "" {
		t.Fatalf("respuesta incompleta: %v", res)
	}

	got, _ := store.GroupBalances(context.Background(), "g-depto")
	if got["u-sofia"] != -1000 || got["u-martin"] != -2000 {
		t.Fatalf("saldos después del pago: %v", got)
	}

	// pago.registrado llega a activity.events (enlazada a todos los eventos)
	var ev struct {
		Type string         `json:"type"`
		Data map[string]any `json:"data"`
	}
	waitFor(t, "el evento pago.registrado", func() bool {
		msg, ok, err := ch.Get("activity.events", true)
		if err != nil || !ok {
			return false
		}
		return json.Unmarshal(msg.Body, &ev) == nil && ev.Type == "pago.registrado"
	})
	if ev.Data["payment_id"] != res.GetId() || ev.Data["from_name"] != "Sofía" || ev.Data["to_name"] != "u-martin" {
		t.Fatalf("datos del evento: %v", ev.Data)
	}
}

func TestRegisterPaymentRechazaDatosInvalidos(t *testing.T) {
	s, _ := newTestServer(t)
	ctx := context.Background()
	cases := []*pb.RegisterPaymentRequest{
		{FromUserId: "a", ToUserId: "b", Amount: 1},             // sin grupo
		{GroupId: "g", FromUserId: "a", ToUserId: "a", Amount: 1}, // a sí mismo
		{GroupId: "g", FromUserId: "a", ToUserId: "b", Amount: 0}, // monto 0
	}
	for _, req := range cases {
		if _, err := s.RegisterPayment(ctx, req); codeOf(err) != codes.InvalidArgument {
			t.Fatalf("%v: esperaba InvalidArgument, llegó %v", req, err)
		}
	}
	if _, err := s.RegisterPayment(cancelledContext(), &pb.RegisterPaymentRequest{GroupId: "g", FromUserId: "a", ToUserId: "b", Amount: 1}); codeOf(err) != codes.Unavailable {
		t.Fatalf("con Mongo sin responder debe ser Unavailable: %v", err)
	}
}

func TestRegisterPaymentConColaDeEventosLlena(t *testing.T) {
	store := newTestStore(t)
	// Un publisher sin goroutine y sin espacio: Publish falla, pero el pago se guarda igual
	s := &server{store: store, publisher: &Publisher{pending: make(chan pendingEvent)}}
	res, err := s.RegisterPayment(context.Background(), &pb.RegisterPaymentRequest{GroupId: "g", FromUserId: "a", ToUserId: "b", Amount: 1})
	if err != nil || res.GetId() == "" {
		t.Fatalf("el pago debía guardarse: %v %v", res, err)
	}
}
