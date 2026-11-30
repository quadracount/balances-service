#!/usr/bin/env sh
# Corre los tests y falla si el coverage queda bajo el mínimo.
# Uso (en balances-service/, necesita Docker):  ./scripts/coverage.sh
#
# No cuenta el código generado (gen/) ni main.go, que solo conecta las piezas.
set -eu

MIN=80

go test -coverprofile=coverage.out ./...
grep -v -e '/gen/' -e '/main.go:' coverage.out > coverage.filtered.out
go tool cover -func=coverage.filtered.out | tail -n 1

TOTAL=$(go tool cover -func=coverage.filtered.out | awk '/^total:/ { sub("%", "", $3); print $3 }')
if awk -v total="$TOTAL" -v min="$MIN" 'BEGIN { exit !(total < min) }'; then
  echo "Coverage $TOTAL% bajo el mínimo de $MIN%"
  exit 1
fi
echo "Coverage $TOTAL% (mínimo $MIN%)"
