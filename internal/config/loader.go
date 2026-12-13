package config

import (
	"fmt"
	"os"

	"github.com/joho/godotenv"
	"gopkg.in/yaml.v3"
)

func Load(path string) (*Config, error) {
	// Reading the configuration file
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf(
			"reading config: %w", err,
		)
	}

	err = godotenv.Load(".env")
	if err != nil {
		return nil, fmt.Errorf(
			"reading config: %w", err,
		)
	}

	var cfg Config
	// Setting up the configuration into the config variable
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf(
			"parsing config: %w", err,
		)
	}

	// Password is stored in the enviroment variable
	cfg.Database.Password = os.Getenv("DB_PASSWORD")
	fmt.Println("Fetched the database password")

	if cfg.Database.Password == "" {
		return nil, fmt.Errorf("DB_PASSWORD is missing")
	}

	return &cfg, nil
}
