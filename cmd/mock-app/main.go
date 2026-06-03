package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/timbermesh/platform/internal/mockapp"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := mockapp.LoadConfig()
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}

	app, err := mockapp.NewApp(cfg, log)
	if err != nil {
		log.Error("init", "error", err)
		os.Exit(1)
	}

	if err := app.Run(context.Background()); err != nil {
		log.Error("run", "error", err)
		os.Exit(1)
	}
}
