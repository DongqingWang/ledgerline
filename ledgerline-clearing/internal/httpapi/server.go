// Package httpapi exposes the clearing service's REST API.
package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/ledgerline/ledgerline-clearing/internal/clearing"
	"github.com/ledgerline/ledgerline-clearing/internal/engineclient"
)

// Server wires the clearing service to HTTP handlers.
type Server struct {
	Svc *clearing.Service
}

// NewMux builds the routing.
func (s *Server) NewMux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("POST /v1/clearing/captures", s.handleIngest)
	mux.HandleFunc("POST /v1/clearing/seals", s.handleSeal)
	mux.HandleFunc("POST /v1/clearing/run", s.handleRun)
	mux.HandleFunc("POST /v1/clearing/close-ready", s.handleCloseReady)
	mux.HandleFunc("GET /v1/clearing/batches", s.handleBatches)
	mux.HandleFunc("GET /v1/clearing/watermark", s.handleWatermark)
	mux.HandleFunc("GET /v1/clearing/audit", s.handleAudit)
	return mux
}

type ingestRequest struct {
	MerchantID string `json:"merchant_id"`
	Currency   string `json:"currency"`
	NetMinor   int64  `json:"net_minor"`
	Ref        string `json:"ref"`
	Cycle      int64  `json:"cycle"`
	SourceID   string `json:"source_id"`
}

type sealRequest struct {
	SourceID string `json:"source_id"`
	Currency string `json:"currency"`
	Cycle    int64  `json:"cycle"`
	Kind     string `json:"kind"` // "authoritative" (default) | "provisional"
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"state": "ok"})
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	var req ingestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid body: "+err.Error())
		return
	}
	if req.MerchantID == "" || req.Currency == "" {
		writeError(w, http.StatusBadRequest, "merchant_id and currency required")
		return
	}
	s.Svc.Ingest(clearing.Capture{MerchantID: req.MerchantID, Currency: req.Currency, NetMinor: req.NetMinor, Ref: req.Ref, Cycle: req.Cycle, SourceID: req.SourceID})
	writeJSON(w, http.StatusOK, map[string]string{"state": "ingested"})
}

func (s *Server) handleSeal(w http.ResponseWriter, r *http.Request) {
	var req sealRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid body: "+err.Error())
		return
	}
	if req.Currency == "" {
		writeError(w, http.StatusBadRequest, "currency required")
		return
	}
	kind := clearing.SealAuthoritative
	if req.Kind == "provisional" {
		kind = clearing.SealProvisional
	}
	s.Svc.IngestSeal(clearing.Seal{SourceID: req.SourceID, Currency: req.Currency, Cycle: req.Cycle, Kind: kind})
	writeJSON(w, http.StatusOK, map[string]string{"state": "sealed"})
}

func (s *Server) handleRun(w http.ResponseWriter, r *http.Request) {
	batch, err := s.Svc.RunClearing(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, batch)
}

func (s *Server) handleCloseReady(w http.ResponseWriter, r *http.Request) {
	batches, err := s.Svc.CloseReadyCycles(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, batches)
}

func (s *Server) handleBatches(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Svc.Batches())
}

func (s *Server) handleWatermark(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Svc.Watermarks())
}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request) {
	ok, problems := s.Svc.Audit()
	writeJSON(w, http.StatusOK, map[string]any{"ok": ok, "problems": problems})
}

func writeErr(w http.ResponseWriter, err error) {
	var le *engineclient.Error
	if errors.As(err, &le) {
		writeError(w, le.StatusCode, le.Message)
		return
	}
	writeError(w, http.StatusBadGateway, err.Error())
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
