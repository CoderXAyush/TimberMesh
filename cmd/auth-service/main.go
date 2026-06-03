package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/timbermesh/platform/internal/auth"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := auth.RunApp(context.Background(), log); err != nil {
		log.Error("run", "error", err)
		os.Exit(1)
	}
}
