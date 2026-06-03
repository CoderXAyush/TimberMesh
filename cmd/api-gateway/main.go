package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/timbermesh/platform/internal/gateway"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := gateway.RunApp(context.Background(), log); err != nil {
		log.Error("run", "error", err)
		os.Exit(1)
	}
}
