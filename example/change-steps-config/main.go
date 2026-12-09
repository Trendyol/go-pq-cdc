package main

import (
	"context"
	"log/slog"
	"os"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/Trendyol/go-pq-cdc/change"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
)

/*
	The same idea as example/change-steps, with the steps in config.yml under
	changes. The connector runs them itself: the listener only logs and acks.

	cd example/change-steps && docker compose up -d --wait && cd -
	cd example/change-steps-config
	go run .

	// from another terminal, in example/change-steps
	docker compose exec -T postgres psql -U cdc_user -d cdc_db <<'SQL'
	INSERT INTO users (name, email, password) VALUES ('ada', 'ada@example.com', 'secret');
	INSERT INTO orders (user_id, status, amount) VALUES (1, 'paid', 49.90);
	DELETE FROM orders WHERE id = 1;
	SQL

	// logged: the user without password, email masked, source_db added;
	// the order with customer_id. The delete never reaches the listener.
*/

func main() {
	ctx := context.Background()

	// A typo in changes, such as an unknown step name, fails here, at startup.
	connector, err := cdc.NewConnectorWithConfigFile(ctx, "config.yml", func(ctx *replication.ListenerContext) {
		if c, ok := change.FromListener(ctx); ok {
			slog.Info("change", "op", c.Op, "table", c.FullName(), "old", c.Old, "new", c.New)
		}

		if err := ctx.Ack(); err != nil {
			slog.Error("ack", "error", err)
		}
	})
	if err != nil {
		slog.Error("new connector", "error", err)
		os.Exit(1)
	}

	defer connector.Close()
	connector.Start(ctx)
}
