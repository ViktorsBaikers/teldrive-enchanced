package main

import (
	"encoding/json"
	"os"

	"github.com/spf13/cobra"

	"github.com/tgdrive/teldrive/v2/internal/app"
	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/logging"
)

func newDiagnoseContentCommand() *cobra.Command {
	loader := config.NewLoader()
	cmd := &cobra.Command{
		Use:   "diagnose-content",
		Short: "Report active files whose referenced Telegram part messages are missing (read-only)",
		Long: `Opens the configured database and Telegram backend without running migrations
or starting workers, lists channel history, and prints JSON describing active
files with missing referenced messages. It never deletes messages or changes
database rows.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loader.Load(cmd.Flags())
			if err != nil {
				return err
			}
			logger, closeLog, err := logging.NewLoggerWithFile(os.Stderr, cfg.Logging.LogLevel, cfg.Logging.LogFormat, cfg.Logging.LogFile)
			if err != nil {
				return err
			}
			defer closeLog()
			files, err := app.DiagnoseBrokenContent(cmd.Context(), cfg, logger)
			if err != nil {
				return err
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			encoder.SetIndent("", "  ")
			return encoder.Encode(map[string]any{"brokenTotal": len(files), "brokenFiles": files})
		},
	}
	loader.RegisterFlags(cmd.Flags())
	return cmd
}
