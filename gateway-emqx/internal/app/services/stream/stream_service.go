package stream

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
)

type client struct {
	conn     *websocket.Conn
	tenantID string
}

type StreamService struct {
	clients        map[*websocket.Conn]*client
	clientsMux     sync.Mutex
	natsConn       *nats.Conn
	allowedOrigins []string
	jwtPubKey      []byte
	upgrader       websocket.Upgrader
}

func NewStreamService(nc *nats.Conn) *StreamService {
	allowed := splitAndTrim(os.Getenv("WS_ALLOWED_ORIGINS"))
	pubKeyPath := os.Getenv("JWT_PUBLIC_KEY_PATH")
	if pubKeyPath == "" {
		pubKeyPath = "public_key.pem"
	}
	pubKey, err := os.ReadFile(pubKeyPath)
	if err != nil {
		log.Printf("stream: could not read JWT public key from %s: %v", pubKeyPath, err)
	}

	s := &StreamService{
		clients:        make(map[*websocket.Conn]*client),
		natsConn:       nc,
		allowedOrigins: allowed,
		jwtPubKey:      pubKey,
	}
	s.upgrader = websocket.Upgrader{
		CheckOrigin: s.checkOrigin,
	}
	go s.listenNATS()
	return s
}

func (s *StreamService) checkOrigin(r *http.Request) bool {
	if len(s.allowedOrigins) == 0 {
		return true
	}
	origin := r.Header.Get("Origin")
	for _, allowed := range s.allowedOrigins {
		if allowed == "*" || allowed == origin {
			return true
		}
	}
	return false
}

// authenticate validates the JWT and returns the tenant_id claim.
// Returns (tenantID, ok). When the public key is not configured, the WS opens
// without auth and tenant filtering is disabled — guarded by an explicit log
// so missing keys are never silent.
func (s *StreamService) authenticate(r *http.Request) (string, bool) {
	if len(s.jwtPubKey) == 0 {
		log.Print("stream: jwt key not configured — telemetry will be unfiltered")
		return "", true
	}
	tokenString := r.URL.Query().Get("token")
	if tokenString == "" {
		auth := r.Header.Get("Authorization")
		if strings.HasPrefix(auth, "Bearer ") {
			tokenString = strings.TrimPrefix(auth, "Bearer ")
		}
	}
	if tokenString == "" {
		return "", false
	}
	key, err := jwt.ParseRSAPublicKeyFromPEM(s.jwtPubKey)
	if err != nil {
		log.Printf("stream: failed to parse jwt public key: %v", err)
		return "", false
	}
	token, err := jwt.Parse(tokenString, func(t *jwt.Token) (interface{}, error) {
		return key, nil
	})
	if err != nil || !token.Valid {
		return "", false
	}
	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return "", false
	}
	data, _ := claims["data"].(map[string]any)
	tenantID, _ := data["tenant_id"].(string)
	if tenantID == "" {
		return "", false
	}
	return tenantID, true
}

func (s *StreamService) HandleWS(w http.ResponseWriter, r *http.Request) {
	tenantID, ok := s.authenticate(r)
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("failed to upgrade to websocket: %v", err)
		return
	}

	c := &client{conn: conn, tenantID: tenantID}
	s.clientsMux.Lock()
	s.clients[conn] = c
	total := len(s.clients)
	s.clientsMux.Unlock()

	log.Printf("ws client connected (tenant=%s). Total: %d", tenantOrAll(tenantID), total)

	defer func() {
		s.clientsMux.Lock()
		delete(s.clients, conn)
		remaining := len(s.clients)
		s.clientsMux.Unlock()
		conn.Close()
		log.Printf("ws client disconnected. Remaining: %d", remaining)
	}()

	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}

func (s *StreamService) listenNATS() {
	_, err := s.natsConn.Subscribe("iot.telemetry.received", func(m *nats.Msg) {
		s.broadcast(m.Data)
	})
	if err != nil {
		log.Printf("failed to subscribe to NATS in stream service: %v", err)
	}
}

// envelope is the minimal shape needed to route the message; we don't care
// about the full schema here, only the tenant tag.
type envelope struct {
	TenantID string `json:"tenant_id"`
}

func (s *StreamService) broadcast(data []byte) {
	var env envelope
	_ = json.Unmarshal(data, &env)
	msgTenant := env.TenantID

	s.clientsMux.Lock()
	defer s.clientsMux.Unlock()

	for conn, c := range s.clients {
		if !allowForTenant(c.tenantID, msgTenant) {
			continue
		}
		if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
			log.Printf("failed to send message to client: %v", err)
			conn.Close()
			delete(s.clients, conn)
		}
	}
}

// allowForTenant returns true when the connection's tenant matches the
// message's tenant. Empty connection tenant means JWT key is unconfigured;
// in that mode we let everything through (same as the pre-auth behavior).
// Empty message tenant is rejected — telemetry without tenant_id is a
// publisher bug and must not leak across tenants.
func allowForTenant(connTenant, msgTenant string) bool {
	if connTenant == "" {
		return true
	}
	if msgTenant == "" {
		return false
	}
	return connTenant == msgTenant
}

func tenantOrAll(t string) string {
	if t == "" {
		return "ALL"
	}
	return t
}

func splitAndTrim(value string) []string {
	if value == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
