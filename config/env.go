// config/env.go - shared environment variable loader for tools.
package config

import (
	"os"
	"path/filepath"
	"strings"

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

// SolrURL returns SOLR_URL (no trailing slash, no /solr suffix), or
// http://localhost:8983 when unset. Call after LoadEnv.
func SolrURL() string {
	if v := strings.TrimRight(os.Getenv("SOLR_URL"), "/"); v != "" {
		return v
	}
	return "http://localhost:8983"
}
