package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"raft-kv-lab/internal/store"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

type peer struct {
	ID      raft.ServerID
	Address raft.ServerAddress
}

type application struct {
	nodeID    string
	publicURL string
	public    map[raft.ServerID]string
	raft      *raft.Raft
	fsm       *store.FSM
}

type statusResponse struct {
	NodeID        string            `json:"node_id"`
	State         string            `json:"state"`
	IsLeader      bool              `json:"is_leader"`
	LeaderID      string            `json:"leader_id,omitempty"`
	LeaderAddress string            `json:"leader_address,omitempty"`
	LeaderURL     string            `json:"leader_url,omitempty"`
	CurrentTerm   uint64            `json:"current_term"`
	CommitIndex   uint64            `json:"commit_index"`
	AppliedIndex  uint64            `json:"applied_index"`
	LastLogIndex  uint64            `json:"last_log_index"`
	Peers         map[string]string `json:"peers"`
	RaftStats     map[string]string `json:"raft_stats"`
}

func main() {
	if err := run(); err != nil {
		log.Fatalf("fatal: %v", err)
	}
}

func run() error {
	nodeID := requiredEnv("NODE_ID")
	httpAddr := env("HTTP_ADDR", ":8080")
	raftBind := env("RAFT_BIND_ADDR", ":7000")
	raftAdvertise := requiredEnv("RAFT_ADVERTISE_ADDR")
	dataDir := env("DATA_DIR", "/data")
	publicURL := strings.TrimRight(env("PUBLIC_URL", ""), "/")
	bootstrapNode := env("BOOTSTRAP", "false") == "true"

	peers, err := parsePeers(requiredEnv("CLUSTER_NODES"))
	if err != nil {
		return err
	}
	publicURLs := parsePublicURLs(env("PUBLIC_URLS", ""))
	if publicURL == "" {
		publicURL = publicURLs[raft.ServerID(nodeID)]
	}
	if publicURL == "" {
		publicURL = "http://localhost:8080"
	}

	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}
	logger := hclog.New(&hclog.LoggerOptions{
		Name:   "raft/" + nodeID,
		Output: os.Stdout,
		Level:  hclog.Info,
	})

	storePath := filepath.Join(dataDir, "raft.db")
	logStore, err := raftboltdb.NewBoltStore(storePath)
	if err != nil {
		return fmt.Errorf("open raft BoltDB: %w", err)
	}
	defer logStore.Close()

	snapshotStore, err := raft.NewFileSnapshotStore(dataDir, 3, os.Stdout)
	if err != nil {
		return fmt.Errorf("open snapshot store: %w", err)
	}

	advertiseAddr, err := net.ResolveTCPAddr("tcp", raftAdvertise)
	if err != nil {
		return fmt.Errorf("resolve RAFT_ADVERTISE_ADDR %q: %w", raftAdvertise, err)
	}
	transport, err := raft.NewTCPTransport(raftBind, advertiseAddr, 5, 10*time.Second, os.Stdout)
	if err != nil {
		return fmt.Errorf("create raft transport: %w", err)
	}
	defer transport.Close()

	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(nodeID)
	config.Logger = logger
	config.LogLevel = "INFO"
	config.HeartbeatTimeout = 800 * time.Millisecond
	config.ElectionTimeout = 800 * time.Millisecond
	config.LeaderLeaseTimeout = 500 * time.Millisecond
	config.CommitTimeout = 50 * time.Millisecond
	config.SnapshotInterval = 30 * time.Second
	config.SnapshotThreshold = 1024
	config.TrailingLogs = 128

	existing, err := raft.HasExistingState(logStore, logStore, snapshotStore)
	if err != nil {
		return fmt.Errorf("check existing raft state: %w", err)
	}
	if bootstrapNode && !existing {
		configuration := raft.Configuration{}
		for _, p := range peers {
			configuration.Servers = append(configuration.Servers, raft.Server{
				ID: p.ID, Address: p.Address, Suffrage: raft.Voter,
			})
		}
		if err := raft.BootstrapCluster(config, logStore, logStore, snapshotStore, transport, configuration); err != nil {
			return fmt.Errorf("bootstrap cluster: %w", err)
		}
		logger.Info("initial three-node cluster configuration bootstrapped")
	}

	fsm := store.NewFSM()
	raftNode, err := raft.NewRaft(config, fsm, logStore, logStore, snapshotStore, transport)
	if err != nil {
		return fmt.Errorf("start raft: %w", err)
	}
	
	defer func() {
		if err := raftNode.Shutdown().Error(); err != nil {
			logger.Warn("Raft shutdown returned error", "error", err)
		}
	}()


	app := &application{nodeID: nodeID, publicURL: publicURL, public: publicURLs, raft: raftNode, fsm: fsm}
	server := &http.Server{
		Addr:              httpAddr,
		Handler:           app.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	logger.Info("HTTP API listening", "address", httpAddr, "raft_bind", raftBind, "raft_advertise", raftAdvertise)
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.ListenAndServe() }()

	shutdownSignal, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	select {
	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server: %w", err)
		}
	case <-shutdownSignal.Done():
		logger.Info("shutdown signal received; closing HTTP server and Raft node")
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			logger.Warn("graceful HTTP shutdown failed", "error", err)
		}
	}
	return nil
}

func (a *application) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "node_id": a.nodeID})
	})
	mux.HandleFunc("GET /status", a.handleStatus)
	mux.HandleFunc("GET /debug/state", a.handleDebugState)
	mux.HandleFunc("GET /kv/{key}", a.handleKV)
	mux.HandleFunc("PUT /kv/{key}", a.handleKV)
	return requestLogger(mux)
}

func (a *application) handleStatus(w http.ResponseWriter, _ *http.Request) {
	leaderAddress, leaderID := a.raft.LeaderWithID()
	stats := a.raft.Stats()
	peerMap := make(map[string]string)
	for id, url := range a.public {
		peerMap[string(id)] = url
	}
	response := statusResponse{
		NodeID:        a.nodeID,
		State:         a.raft.State().String(),
		IsLeader:      a.raft.State() == raft.Leader,
		LeaderID:      string(leaderID),
		LeaderAddress: string(leaderAddress),
		LeaderURL:     a.public[leaderID],
		CurrentTerm:   a.raft.CurrentTerm(),
		CommitIndex:   a.raft.CommitIndex(),
		AppliedIndex:  a.raft.AppliedIndex(),
		LastLogIndex:  a.raft.LastIndex(),
		Peers:         peerMap,
		RaftStats:     stats,
	}
	if response.LeaderURL == "" && leaderID == raft.ServerID(a.nodeID) {
		response.LeaderURL = a.publicURL
	}
	writeJSON(w, http.StatusOK, response)
}

func (a *application) handleDebugState(w http.ResponseWriter, _ *http.Request) {
	items, commandIndex := a.fsm.State()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"node_id":                a.nodeID,
		"applied_index":          a.raft.AppliedIndex(),
		"fsm_last_command_index": commandIndex,
		"items":                  items,
	})
}

func (a *application) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.PathValue("key"))
	if key == "" || strings.Contains(key, "/") {
		writeError(w, http.StatusBadRequest, "key must be a non-empty single path segment")
		return
	}

	if a.raft.State() != raft.Leader {
		a.redirectToLeader(w, r)
		return
	}

	switch r.Method {
	case http.MethodPut:
		a.handlePut(w, r, key)
	case http.MethodGet:
		a.handleGet(w, key)
	default:
		w.Header().Set("Allow", "GET, PUT")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (a *application) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	var request struct {
		Value string `json:"value"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be JSON: {\"value\":\"...\"}")
		return
	}

	// A successful Apply future means the entry was committed by a Raft quorum
	// and applied to this node's finite state machine.
	command, err := json.Marshal(store.Command{Operation: "PUT", Key: key, Value: request.Value})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "cannot encode command")
		return
	}
	future := a.raft.Apply(command, 8*time.Second)
	completed := make(chan error, 1)
	go func() { completed <- future.Error() }()
	select {
	case err := <-completed:
		if err != nil {
			if a.raft.State() != raft.Leader {
				a.redirectToLeader(w, r)
				return
			}
			writeError(w, http.StatusServiceUnavailable, "raft could not commit the write: "+err.Error())
			return
		}
		result := future.Response()
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"status": "committed", "node_id": a.nodeID, "leader_id": a.nodeID,
			"result": result,
		})
	case <-time.After(10 * time.Second):
		writeError(w, http.StatusGatewayTimeout, "timed out waiting for Raft quorum; commit outcome may be unknown")
	}
}

func (a *application) handleGet(w http.ResponseWriter, key string) {
	// VerifyLeader performs a quorum round-trip. Barrier then waits until all
	// prior committed entries have reached the FSM before returning a value.
	if err := a.raft.VerifyLeader().Error(); err != nil {
		writeError(w, http.StatusServiceUnavailable, "leader could not verify quorum: "+err.Error())
		return
	}
	if err := a.raft.Barrier(5 * time.Second).Error(); err != nil {
		writeError(w, http.StatusServiceUnavailable, "read barrier failed: "+err.Error())
		return
	}
	value, ok := a.fsm.Get(key)
	if !ok {
		writeError(w, http.StatusNotFound, "key not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"key": key, "value": value, "node_id": a.nodeID,
		"leader_id": a.nodeID, "applied_index": a.raft.AppliedIndex(),
	})
}

func (a *application) redirectToLeader(w http.ResponseWriter, r *http.Request) {
	_, leaderID := a.raft.LeaderWithID()
	leaderURL := a.public[leaderID]
	if leaderURL == "" && leaderID == raft.ServerID(a.nodeID) {
		leaderURL = a.publicURL
	}
	if leaderID == "" || leaderURL == "" {
		writeError(w, http.StatusServiceUnavailable, "no known leader; cluster may be electing or have no quorum")
		return
	}
	destination := leaderURL + r.URL.RequestURI()
	w.Header().Set("Location", destination)
	writeJSON(w, http.StatusTemporaryRedirect, map[string]string{
		"error": "not_leader", "leader_id": string(leaderID), "leader_url": leaderURL,
	})
}

func parsePeers(raw string) ([]peer, error) {
	var peers []peer
	seen := make(map[string]bool)
	for _, item := range strings.Split(raw, ",") {
		parts := strings.SplitN(strings.TrimSpace(item), "=", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return nil, fmt.Errorf("invalid CLUSTER_NODES item %q; expected id=host:port", item)
		}
		if seen[parts[0]] {
			return nil, fmt.Errorf("duplicate peer id %q", parts[0])
		}
		seen[parts[0]] = true
		peers = append(peers, peer{ID: raft.ServerID(parts[0]), Address: raft.ServerAddress(parts[1])})
	}
	if len(peers) != 3 {
		return nil, fmt.Errorf("this assignment requires exactly 3 nodes; CLUSTER_NODES has %d", len(peers))
	}
	return peers, nil
}

func parsePublicURLs(raw string) map[raft.ServerID]string {
	result := make(map[raft.ServerID]string)
	for _, item := range strings.Split(raw, ",") {
		parts := strings.SplitN(strings.TrimSpace(item), "=", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			result[raft.ServerID(parts[0])] = strings.TrimRight(parts[1], "/")
		}
	}
	return result
}

func requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("http method=%s path=%s duration=%s", r.Method, r.URL.Path, time.Since(start).Round(time.Millisecond))
	})
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func requiredEnv(key string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		log.Fatalf("required environment variable %s is not set", key)
	}
	return value
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
