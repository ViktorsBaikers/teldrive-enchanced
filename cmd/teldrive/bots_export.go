package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/mattn/go-isatty"
	"github.com/spf13/cobra"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/database"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
)

func newBotsCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "bots", Short: "Work with the Telegram bots in the database"}
	cmd.AddCommand(newBotsExportCommand())
	return cmd
}

func newBotsExportCommand() *cobra.Command {
	loader := config.NewLoader()
	var userID int64
	var show bool
	cmd := &cobra.Command{
		Use:   "export",
		Short: "Print the bot tokens, one per line, for Settings → Telegram bots (read-only)",
		Long: `Reads the bots of one user from the configured database, decrypts their tokens
with security.data-key and prints them to standard output, one per line. Disabled
bots are included. It only reads: it runs no migrations, starts no workers and
does not connect to Telegram.

Whoever has a token controls the bot. Keep the output out of logs and shared
folders, and delete it after the import.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if file, ok := cmd.OutOrStdout().(interface{ Fd() uintptr }); ok && !show && (isatty.IsTerminal(file.Fd()) || isatty.IsCygwinTerminal(file.Fd())) {
				return errors.New("the tokens would appear on the screen; redirect the output, or pass --show")
			}
			cfg, err := loader.Load(cmd.Flags())
			if err != nil {
				return err
			}
			if err := sqlcgen.ConfigureSchema(cfg.Database.Schema); err != nil {
				return fmt.Errorf("configure database schema: %w", err)
			}
			cipher, err := secureblob.New(cfg.Security.DataKey)
			if err != nil {
				return fmt.Errorf("create secure data cipher: %w", err)
			}
			pool, err := database.Open(cmd.Context(), cfg.Database)
			if err != nil {
				return err
			}
			defer pool.Close()
			tokens, err := bots.ExportTokens(cmd.Context(), sqlcgen.New(pool), cipher, userID)
			if err != nil {
				return err
			}
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), strings.Join(tokens, "\n")); err != nil {
				return fmt.Errorf("write the tokens: %w", err)
			}
			fmt.Fprintf(cmd.ErrOrStderr(), "Exported %d bot tokens. Whoever has them controls the bots: delete the output after the import.\n", len(tokens))
			return nil
		},
	}
	cmd.Flags().Int64Var(&userID, "user", 0, "Telegram user ID of the owner of the bots (needed if more than one user has bots)")
	cmd.Flags().BoolVar(&show, "show", false, "Print the tokens even if the output is a terminal")
	loader.RegisterFlags(cmd.Flags())
	return cmd
}
