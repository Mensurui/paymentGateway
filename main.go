package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo"
	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	QueueName = "payment_processing"
	WorkerCount = 5
)


type Payment struct {
	ID        uuid.UUID `json:"id,omitempty"`
	Amount    float64   `json:"amount,omitempty"`
	Currency  string    `json:"currency,omitempty"`
	Reference string    `json:"reference,omitempty"`
	Status string 
	CreatedAt time.Time
}

type CreatePaymentRequest struct {
	Amount    float64 `json:"amount,omitempty"`
	Currency  string  `json:"currency,omitempty"`
	Reference string  `json:"reference,omitempty"`
}

type App struct{
	DB *pgxpool.Pool
	Rabbit *amqp.Channel
	Logger *slog.Logger
}

func (app *App) CreatePayment(c echo.Context)error{
	var req CreatePaymentRequest
	if err := c.Bind(&req); err != nil{
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "invalid input"})
	}
	if req.Amount <= 0 || (req.Currency != "ETB") || req.Reference == ""{
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "validation failed"})
	}
	var paymentID uuid.UUID
	err := app.DB.QueryRow(context.Background(),
				`INSERT INTO payments (amount, currency, reference, status) VALUES ($1, $2, $3, 'PENDING') RETURNING id`,
		req.Amount, req.Currency, req.Reference).Scan(&paymentID)
if err != nil {
		app.Logger.Error("failed to insert payment", "error", err)
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": "db error"})
	}
	msgBody, err := json.Marshal(map[string]interface{}{"payment_id": paymentID})
	if err != nil{
		app.Logger.Error("failed to marshall payment", "error", err)
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": "db error"})
	}
	err = app.Rabbit.PublishWithContext(context.Background(), "", QueueName, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body: msgBody,
	})
	if err != nil {
		app.Logger.Error("failed to publish message", "error", err)
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": "messaging error"})
	}

	return c.JSON(http.StatusCreated, map[string]interface{}{
		"payment_id": paymentID,
		"status":     "PENDING",
	})
}

func (app *App) GetPayment(c echo.Context)error{
	idStr := c.Param("id")
	var p Payment
	err := app.DB.QueryRow(context.Background(),
		`SELECT id, amount, currency, reference, status, created_at FROM payments WHERE id=$1`,
		idStr).Scan(&p.ID, &p.Amount, &p.Currency, &p.Reference, &p.Status, &p.CreatedAt)

	if err != nil {
		return c.JSON(http.StatusNotFound, map[string]string{"error": "payment not found"})
	}

	return c.JSON(http.StatusOK, p)
}

func (app *App) processPayment(ctx context.Context, paymentID uuid.UUID)error{
	tx, err := app.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var currentStatus string
	err = tx.QueryRow(ctx, "SELECT status FROM payments WHERE id=$1 FOR UPDATE", paymentID).Scan(&currentStatus)
	if err != nil{
		return err
	}

	if currentStatus != "PENDING"{
		app.Logger.Info("payment already processed", "id", paymentID, "status", currentStatus)
		return nil
	}

	time.Sleep(500 * time.Millisecond) // Simulating work
	newStatus := "SUCCESS"
	if rand.Intn(10) < 2 { 
		newStatus = "FAILED"
	}
	_, err = tx.Exec(ctx, "UPDATE payments SET status=$1 WHERE id=$2", newStatus, paymentID)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (app *App) startWorkerPool(ctx context.Context, jobs <-chan amqp.Delivery, wg *sync.WaitGroup){
	for i:= 0; i<WorkerCount; i++{
		wg.Add(1)
		go func(workerID int){
			defer wg.Done()
			app.Logger.Info("worker started", "worker_id", workerID)
			for msg := range jobs{
				var payload struct{
					PaymentID uuid.UUID `json:"payment_id"`
				}
				if err := json.Unmarshal(msg.Body, &payload); err != nil{
					app.Logger.Error("invalid message format", "error", err)
					msg.Nack(false, false)
					continue
				}
				app.Logger.Info("processing payment", "id", payload.PaymentID, "worker", workerID)

				err := app.processPayment(ctx, payload.PaymentID)
				if err != nil {
					app.Logger.Error("processing failed, retrying", "error", err)
					msg.Nack(false, true)
				} else {
					msg.Ack(false)
					app.Logger.Info("payment processed successfully", "id", payload.PaymentID)
				}
			}
		}(i)
	}
}

func main(){
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	dbPool, err := pgxpool.New(context.Background(), os.Getenv("DATABASE_URL"))
	if err != nil {
		panic("DB init failed: " + err.Error())
	}
	defer dbPool.Close()
	schema := `
CREATE TABLE IF NOT EXISTS payments (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    amount NUMERIC(10, 2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    reference VARCHAR(255) NOT NULL UNIQUE,
    status VARCHAR(50) NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);`

_, err = dbPool.Exec(context.Background(), schema)
if err != nil {
    panic("failed to create schema: " + err.Error())
}
logger.Info("table/schema created")
	rmqConn, err := amqp.Dial(os.Getenv("RABBITMQ_URL"))
	if err != nil {
		panic("Rabbit init failed: " + err.Error())
	}
	defer rmqConn.Close()

	ch, err := rmqConn.Channel()
	if err != nil {
		panic(err)
	}
	defer ch.Close()
	_, err = ch.QueueDeclare(QueueName, true, false, false, false, nil)
	if err != nil {
		panic(err)
	}

	app := &App{
		DB:     dbPool,
		Rabbit: ch,
		Logger: logger,
	}
	msgs, err := ch.Consume(QueueName, "", false, false, false, false, nil)
	if err != nil {
		panic(err)
	}
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	app.startWorkerPool(ctx, msgs, &wg)

	e := echo.New()
	e.POST("/payments", app.CreatePayment)
	e.GET("/payments/:id", app.GetPayment)

	go func() {
		if err := e.Start(":8080"); err != nil && !errors.Is(err, http.ErrServerClosed) {
			e.Logger.Fatal("shutting down the server")
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	cancel()

	ctxShutdown, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := e.Shutdown(ctxShutdown); err != nil {
		e.Logger.Fatal(err)
	}
	
	logger.Info("Server exited")
}
