// config/env.go - shared environment variable loader for tools.
package config

import (
	"os"
	"path/filepath"

	"github.com/joho/godotenv"
)

// LoadEnv loads environment variables from envFile when given, otherwise tries
// ~/tools/.env then .env in the current directory. Already-set variables are
// not overwritten.
func LoadEnv(envFile string) {
	if envFile != "" {
		_ = godotenv.Load(envFile)
		return
	}
	if home, err := os.UserHomeDir(); err == nil {
		_ = godotenv.Load(filepath.Join(home, "tools", ".env"))
	}
	_ = godotenv.Load()
}
