// config.go — datastore configuration read from environment variables.
package datastore

import "os"

// MySQLConfig holds the pieces of a MySQL connection, read from the DB_* env vars.
type MySQLConfig struct {
	Host     string
	Port     string
	User     string
	Password string
	Name     string
}

// MySQLFromEnv reads the DB_* environment variables.
func MySQLFromEnv() MySQLConfig {
	return MySQLConfig{
		Host:     os.Getenv("DB_HOST"),
		Port:     os.Getenv("DB_PORT"),
		User:     os.Getenv("DB_USER"),
		Password: os.Getenv("DB_PASSWORD"),
		Name:     os.Getenv("DB_NAME"),
	}
}
