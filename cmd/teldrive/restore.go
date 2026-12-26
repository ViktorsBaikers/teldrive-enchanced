package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/knadh/koanf/parsers/toml"
	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/tgdrive/teldrive/v2/internal/backup"
	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/database"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
)

func newRestoreCommand() *cobra.Command {
	loader := config.NewLoader()
	var passwordFile, keysFile string
	cmd := &cobra.Command{
		Use:   "restore <file>",
		Short: "Restore a database copy into an empty database",
		Long: `Restore a copy that TelDrive made of its database.

The configured database must be empty, and nothing else may be connected to it. The whole file is
checked before the first change, and every table is compared with the copy before the end.

The background workers stay off in the restored database, because their cleanup could delete
Telegram messages that are still in use. Check the restored drive first, then run
"teldrive resume-workers".`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loader.LoadUnchecked(cmd.Flags())
			if err != nil {
				return err
			}
			file, err := os.Open(args[0])
			if err != nil {
				return fmt.Errorf("open the copy: %w", err)
			}
			defer file.Close()
			password, err := readPassword(cmd.ErrOrStderr(), passwordFile)
			if err != nil {
				return err
			}
			restored, err := backup.Restore(cmd.Context(), cfg.Database, file, password, func(keys backup.Keys) error {
				if keysFile != "" {
					return writeKeys(keysFile, keys)
				}
				return checkKeys(backup.KeysOf(cfg), keys)
			})
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "Restored %d rows in %d tables from the copy of %s (TelDrive %s).\n",
				restored.Manifest.Rows(), len(restored.Manifest.Tables), restored.Header.CreatedAt.UTC().Format("2006-01-02 15:04 UTC"), restored.Header.Version)
			if len(restored.Unknown) > 0 {
				fmt.Fprintf(out, "Not restored, because TelDrive does not have these tables: %s. They are still in the copy.\n", strings.Join(restored.Unknown, ", "))
			}
			if keysFile != "" {
				fmt.Fprintf(out, "The keys are in %s. Put them into the configuration before you start TelDrive, then delete the file.\n", keysFile)
			}
			fmt.Fprintln(out, `The background workers stay off. Check the restored drive, then run "teldrive resume-workers" and start TelDrive again.`)
			return nil
		},
	}
	cmd.Flags().StringVar(&passwordFile, "password-file", "", "File with the password of the copy; without it the password is asked for")
	cmd.Flags().StringVar(&keysFile, "keys-file", "", "Write the keys of the copy to this new file, as a part of a TOML configuration")
	loader.RegisterFlags(cmd.Flags())
	return cmd
}

func newResumeWorkersCommand() *cobra.Command {
	loader := config.NewLoader()
	cmd := &cobra.Command{
		Use:   "resume-workers",
		Short: "Let the background workers run again after a restore",
		Long: `Let the background workers run again in a restored database.

The cleanup then deletes the Telegram messages of uploads that the restored database does not know,
and purges files whose time in the trash has passed. Do not run this while another installation
uses the same channels.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loader.LoadDatabase(cmd.Flags())
			if err != nil {
				return err
			}
			if err := sqlcgen.ConfigureSchema(cfg.Schema); err != nil {
				return fmt.Errorf("configure database schema: %w", err)
			}
			pool, err := database.Open(cmd.Context(), cfg)
			if err != nil {
				return err
			}
			defer pool.Close()
			hold, err := backup.ReleaseWorkers(cmd.Context(), pool)
			if err != nil {
				return err
			}
			if hold == nil {
				fmt.Fprintln(cmd.OutOrStdout(), "The background workers were not held in this database.")
				return nil
			}
			fmt.Fprintln(cmd.OutOrStdout(), "The background workers run again after the next start of TelDrive.")
			return nil
		},
	}
	loader.RegisterFlags(cmd.Flags())
	return cmd
}

func readPassword(prompt io.Writer, path string) (string, error) {
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read the password: %w", err)
		}
		return string(bytes.TrimRight(data, "\r\n")), nil
	}
	if !term.IsTerminal(int(os.Stdin.Fd())) {
		return "", errors.New("there is no terminal to ask for the password, use --password-file")
	}
	fmt.Fprint(prompt, "Password of the copy: ")
	password, err := term.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(prompt)
	if err != nil {
		return "", fmt.Errorf("read the password: %w", err)
	}
	return string(password), nil
}

// checkKeys names the settings that do not fit the copy, but never shows a key.
func checkKeys(configured, copied backup.Keys) error {
	var differ []string
	if configured.DataKey != copied.DataKey {
		differ = append(differ, "security.data-key")
	}
	if configured.SigningKey != copied.SigningKey {
		differ = append(differ, "security.signing-key")
	}
	for _, number := range slices.Sorted(maps.Keys(copied.EncryptionKeysByNumber)) {
		if configured.EncryptionKeysByNumber[number] != copied.EncryptionKeysByNumber[number] {
			differ = append(differ, "encryption.keys "+strconv.Itoa(int(number)))
		}
	}
	if len(differ) > 0 {
		return fmt.Errorf("the configuration does not have the keys of the copy (%s); repeat with --keys-file to get them, nothing was changed", strings.Join(differ, ", "))
	}
	return nil
}

func writeKeys(path string, keys backup.Keys) error {
	encryption := map[string]any{}
	for number, key := range keys.EncryptionKeysByNumber {
		encryption[strconv.Itoa(int(number))] = key
	}
	settings := map[string]any{"security": map[string]any{"data-key": keys.DataKey, "signing-key": keys.SigningKey}}
	if len(encryption) > 0 {
		settings["encryption"] = map[string]any{"active-key-version": int64(keys.ActiveEncryptionKey), "keys": encryption}
	}
	content, err := toml.Parser().Marshal(settings)
	if err != nil {
		return fmt.Errorf("write the keys: %w", err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		// A restore that stopped is repeated with the same command.
		if existing, readErr := os.ReadFile(path); readErr == nil && bytes.Equal(existing, content) {
			return nil
		}
	}
	if err != nil {
		return fmt.Errorf("write the keys: %w", err)
	}
	_, err = file.Write(content)
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return fmt.Errorf("write the keys: %w", err)
	}
	return nil
}
