# paymentGateway
## Create a Payment
```
curl -X POST http://localhost:8080/payments \
  -H "Content-Type: application/json" \
  -d '{
    "amount": 150.50,
    "currency": "ETB",
    "reference": "REF-001"
  }'
```

## Check the Status
```
curl http://localhost:8080/payments/<PAYMENT_ID>
```
- use the payment uuid generated from the previous step

## Test Concurrency & Idempotency

To prove the system is "production-ready," try to "double-process" a payment. Since our logic checks the status inside a row-locked transaction, a second worker cannot overwrite a finished payment.
```
curl -X POST http://localhost:8080/payments \
  -H "Content-Type: application/json" \
  -d '{
    "amount": 150.50,
    "currency": "ETB",
    "reference": "REF-001"
  }'
```
