package handler

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"orders-service/internal/db"
	"orders-service/internal/model"

	"github.com/gorilla/mux"
)

type OrderHandler struct{}

func NewOrderHandler() *OrderHandler {
	return &OrderHandler{}
}

func (h *OrderHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	var req model.CreateOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondError(w, http.StatusBadRequest, "Invalid request body: "+err.Error())
		return
	}

	if req.UserID <= 0 {
		respondError(w, http.StatusBadRequest, "user_id must be greater than 0")
		return
	}
	if req.Amount <= 0 {
		respondError(w, http.StatusBadRequest, "amount must be greater than 0")
		return
	}

	orderID, err := db.CreateOrderWithOutbox(r.Context(), &req)
	if err != nil {
		log.Printf("Error creating order: %v", err)
		respondError(w, http.StatusInternalServerError, "Failed to create order: "+err.Error())
		return
	}

	response := model.CreateOrderResponse{
		OrderID: orderID,
		Message: "Order created successfully",
	}

	respondJSON(w, http.StatusCreated, response)
	log.Printf("Order created: ID=%d, UserID=%d, Amount=%.2f", orderID, req.UserID, req.Amount)
}

func (h *OrderHandler) GetOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	vars := mux.Vars(r)
	orderIDStr := vars["id"]
	if orderIDStr == "" {
		respondError(w, http.StatusBadRequest, "order id is required")
		return
	}

	var orderID int64
	if _, err := fmt.Sscanf(orderIDStr, "%d", &orderID); err != nil {
		respondError(w, http.StatusBadRequest, "invalid order id")
		return
	}

	order, err := db.GetOrder(r.Context(), orderID)
	if err != nil {
		respondError(w, http.StatusNotFound, "Order not found")
		return
	}

	respondJSON(w, http.StatusOK, order)
}

func (h *OrderHandler) Health(w http.ResponseWriter, r *http.Request) {
	respondJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": "orders-service"})
}

func respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func respondError(w http.ResponseWriter, status int, message string) {
	respondJSON(w, status, map[string]string{"error": message})
}
