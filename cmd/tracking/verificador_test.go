package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	emisorBueno = "https://cognito-idp.us-east-1.amazonaws.com/us-east-1_prueba"
	audPrueba   = "tracking"
)

// jwksDePrueba sirve un JWKS con una sola clave RSA y devuelve con qué firmar.
func jwksDePrueba(t *testing.T) (url string, firmar func(jwt.MapClaims) string) {
	t.Helper()
	clave, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	b64 := base64.RawURLEncoding.EncodeToString
	cuerpo, _ := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kid": "k1", "kty": "RSA", "alg": "RS256",
		"n": b64(clave.N.Bytes()), "e": b64(big.NewInt(int64(clave.E)).Bytes()),
	}}})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write(cuerpo) }))
	t.Cleanup(srv.Close)
	return srv.URL, func(c jwt.MapClaims) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
		tok.Header["kid"] = "k1"
		s, err := tok.SignedString(clave)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}

func token(iss, tokenUse string) jwt.MapClaims {
	c := jwt.MapClaims{"sub": "u1", "rol": "monitorista", "aud": audPrueba, "iss": iss, "exp": time.Now().Add(time.Hour).Unix()}
	if tokenUse != "" {
		c["token_use"] = tokenUse
	}
	return c
}

// DEC-188 #2: con JWT_ISSUER solo pasa el access token de ese emisor; con o sin
// JWT_ISSUER el ID token de Cognito no autoriza. Sin JWT_ISSUER se avisa y el
// token sin token_use (Keycloak) sigue pasando.
func TestVerificadorDeLaLectura(t *testing.T) {
	url, firmar := jwksDePrueba(t)
	casos := []struct {
		nombre, emisor string
		claims         jwt.MapClaims
		pasa           bool
	}{
		{"con emisor: access del emisor correcto", emisorBueno, token(emisorBueno, "access"), true},
		{"con emisor: access de otro emisor", emisorBueno, token("https://otro.invalid", "access"), false},
		{"con emisor: ID token", emisorBueno, token(emisorBueno, "id"), false},
		{"sin emisor: ID token", "", token(emisorBueno, "id"), false},
		{"sin emisor: token sin token_use (Keycloak)", "", token("https://keycloak.local/realms/ai27", ""), true},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			v := nuevoVerificador(url, audPrueba, c.emisor, slog.New(slog.DiscardHandler))
			_, err := v.VerifyToken(context.Background(), firmar(c.claims))
			if (err == nil) != c.pasa {
				t.Fatalf("pasa = %v, se esperaba %v (err: %v)", err == nil, c.pasa, err)
			}
		})
	}
}

func TestVerificadorSinEmisorAvisaUnaVez(t *testing.T) {
	var buf bytes.Buffer
	nuevoVerificador("https://jwks.invalid/keys", audPrueba, "", slog.New(slog.NewJSONHandler(&buf, nil)))
	if n := strings.Count(buf.String(), envEmisor); n != 1 {
		t.Fatalf("avisos de %s = %d, se esperaba 1: %s", envEmisor, n, buf.String())
	}
	buf.Reset()
	nuevoVerificador("https://jwks.invalid/keys", audPrueba, emisorBueno, slog.New(slog.NewJSONHandler(&buf, nil)))
	if buf.Len() != 0 {
		t.Fatalf("con emisor no debe avisar: %s", buf.String())
	}
}
