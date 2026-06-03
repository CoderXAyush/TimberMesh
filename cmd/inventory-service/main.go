package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/timbermesh/platform/internal/inventory"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := inventory.RunApp(context.Background(), log); err != nil {
		log.Error("run", "error", err)
		os.Exit(1)
	}
}
