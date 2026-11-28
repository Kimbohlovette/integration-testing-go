# Integration testing in Go

This is the code for my talk "Test where it breaks: integration testing for five kinds of microservices". It's a small online shop split into services, and each kind of service has the integration tests the talk says to write first.

It's meant to be read, and to be run on a laptop. It isn't meant for production: some parts are simpler than they should be, and the list near the end says which. If you find a mistake, please open an issue. I'd like to know.

## The shop

A customer talks to the gateway, which is the only way in. The gateway checks the login token and passes the request on to orders. Orders asks stock, over gRPC, to set the items aside, saves the order, and publishes an order.placed event to RabbitMQ. Notifications reads that event and emails the receipt. When the customer pays, the payment provider calls payments with a webhook, and payments tells orders that the order is paid. Every night at 2 a.m. Douala time, the cleanup job cancels orders that are still unpaid after 24 hours.

Each program has its main() in cmd/ and its code in internal/. Each service has its own Postgres database, and the cleanup job uses the orders database. The stock API is in proto/stock/v1/stock.proto, and the Go code generated from it is in gen/.

## Running the tests

You need Go 1.26 or newer, and Docker.

    go test ./...

The tests start real Postgres and RabbitMQ containers with Testcontainers, and remove them when they finish. The first run downloads the images, so it's slower than the next ones. On a GitHub runner, the first run, with the race detector on, took about a minute. A second run, without it and with the images already there, took about 20 seconds.

Each test package shares one Postgres container between its tests, but every test gets its own new database, so tests don't see each other's data. The RabbitMQ tests do the same thing with queue names.

The gateway tests and the time zone test don't need Docker:

    go test ./internal/gateway
    go test ./internal/cleanup -run NextRun

## Where each slide's tests are

### Event consumer: notifications

internal/notifications/consumer_test.go runs the real consumer against a real RabbitMQ, with a fake mail server that records what it was asked to send.

TestSameEventTwiceSendsOneEmail publishes the same event twice, then a marker event, and waits for the marker's email. Only then do we know the consumer is past the duplicate, so only then can we count the receipts. TestUnreadableMessageGoesToTheDeadLetterQueue sends a message that isn't JSON, and checks that it ends up in the dead-letter queue and that the next message still gets through. TestCrashHalfwayTheMessageComesBack makes the mail server fail once, so the consumer stops without acknowledging the message, then checks that a restarted consumer gets the same message again. TestCancelledBeforePlacedSendsNoReceipt and TestNewFieldsAndTypesFromANewerProducer cover the last two lines of the slide.

### API gateway: gateway

internal/gateway/gateway_test.go runs the real gateway code with the real config file, deploy/gateway.yaml. Only the addresses of the services behind it change, so they point at fake services that record every request they get.

TestRoutes checks that each route reaches the right service, and that /internal/... can't be reached from outside, not even as /orders/../internal/.... TestLogin checks that a missing, wrong or expired token gets a 401, and that a good token passes the user ID on. TestClientCannotPickItsOwnUserID sends X-User-Id: admin with a token for user-7, and checks that orders saw user-7. TestSlowUpstreamRetriesOnlySafeMethods checks that a slow POST is sent once and a slow GET is tried twice. TestRateLimit sends 60 requests and expects the 61st to get a 429.

Here the gateway is a small Go program, so the test runs its real code in the test process. With Kong, Envoy or nginx you would start the real image with Testcontainers instead, and point it at fakes running in your test.

### gRPC service: stock

internal/stock/stock_test.go starts the real server, built by stock.NewServer just like in main(), on bufconn. That's an in-memory connection that comes with grpc-go: messages are really encoded and interceptors really run, there's just no network port. The database is a real Postgres.

TestErrorsHaveTheRightCode checks NotFound, InvalidArgument and FailedPrecondition. TestDatabaseDownIsUnavailable stops Postgres during the test and expects Unavailable. TestServerStopsWhenTheCallerGivesUp holds a row lock so that a call has to wait, lets the caller's deadline pass, and then checks that the server didn't reserve anything after the caller left. TestCallsNeedTheToken checks that the auth interceptor runs. TestBiggestCatalogFitsInOneReply checks that 20,000 items fit under grpc-go's 4 MB limit, and shows that 40,000 don't. TestReserveIsSafeToRetry checks that a retry with the same order ID doesn't take the items twice.

The last line of the slide, buf breaking, runs in CI on every pull request. See .github/workflows/ci.yml.

The orders tests in internal/orders/orders_test.go are the other side of this. Orders talks to the real stock server there, not a fake. That's the bug from the story at the start of the talk: a fake would have kept sending the old field.

### Webhook handler: payments

internal/payments/payments_test.go uses the real handler and the real worker with a real database. Only the orders service is fake. The payloads are fixtures in internal/payments/testdata, signed in the test with a test secret.

TestSignatureChecks covers a good signature, a wrong secret, a body changed after signing, and no signature at all. TestOldSignatureIsRejected checks that 6 minutes old is rejected and 4 minutes old is fine. TestSignatureIsCheckedOnTheRawBody makes sure the fixture keeps the provider's spaces and line breaks, which a handler that encodes the JSON again would lose. TestSameEventTwiceMarksPaidOnce, TestEventsOutOfOrderEndInTheRightState and TestSlowWorkDoesNotSlowTheWebhook cover the rest of the slide.

### Cron job: cleanup

internal/cleanup/job_test.go calls job.Run(ctx, now) with a real database, and sets now to 2 a.m. in Douala on 28 November 2026. Nobody waits for 2 a.m.

TestRunTwiceGivesTheSameResult, TestOnlyOneCopyRunsAtATime, TestCrashHalfwayTheNextRunFinishes and TestOnlyOrdersUnpaidForMoreThan24HoursAreCancelled match the slide line by line. TestNextRunIsTwoAMInDouala checks that 2 a.m. in Douala is 01:00 UTC. deploy/cleanup-cronjob.yaml shows how the job would run on Kubernetes, with the time zone set and concurrencyPolicy: Forbid.

## Running the whole shop

    docker compose up --build --wait
    go test -tags e2e ./e2e

The e2e test places an order through the gateway, waits for the receipt in Mailpit, sends a signed payment webhook, and waits until the order is paid. It's the only end-to-end test, on purpose: it's slow, and it can fail for reasons that have nothing to do with your change.

To try it by hand:

    TOKEN=$(go run ./cmd/devtools token user-7)
    curl -s localhost:8080/orders -H "Authorization: Bearer $TOKEN" -d '{"item": "apple", "quantity": 2}'

Open http://localhost:8025 to see the receipt. Then pay for the order and look at it again, using the id from the first answer:

    go run ./cmd/devtools pay ord_...
    curl -s localhost:8080/orders/ord_... -H "Authorization: Bearer $TOKEN"

When you're done, `docker compose down --volumes` stops everything and deletes the data. The Makefile has short names for all of these commands.

## What I would change before using this for real

- Save the order.placed event in the same transaction as the order (an "outbox" table) and publish it from there. Today, if RabbitMQ is down at the moment an order is placed, the customer never gets a receipt.
- Refund payments that arrive for orders that were already cancelled. Today payments only logs them.
- Keep the gateway's rate limit counts somewhere shared, like Redis. Today each copy of the gateway counts on its own, and the counts are lost when it restarts.
- Give each service its own Postgres server and user. One server just keeps the laptop setup small.

## Questions and corrections

If something here doesn't match what you've seen in your own systems, or is just wrong, please open an issue or a pull request.
