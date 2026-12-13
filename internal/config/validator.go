package config

import "fmt"

func Validate(cfg *Config) error {

    db := cfg.Database

    if db.Host == "" {
        return fmt.Errorf("database host is required")
    }

    if db.Port <= 0 || db.Port > 65535 {
        return fmt.Errorf("invalid database port")
    }

    if db.User == "" {
        return fmt.Errorf("database user is required")
    }

    if db.Name == "" {
        return fmt.Errorf("database name is required")
    }

    if db.Password == "" {
        return fmt.Errorf("DB_PASSWORD is required")
    }

    if db.MaxConnections <= 0 {
        return fmt.Errorf("invalid max connections")
    }

    if db.MinConnections < 0 ||
        db.MinConnections > db.MaxConnections {
        return fmt.Errorf("invalid min connections")
    }

    return nil
}