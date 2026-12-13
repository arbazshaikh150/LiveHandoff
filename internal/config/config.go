package config

type Config struct {
    Application      ApplicationConfig      `yaml:"application"`
    Server           ServerConfig           `yaml:"server"`
    Database         DatabaseConfig         `yaml:"database"`
    Kafka            KafkaConfig            `yaml:"kafka"`
    Workers          []WorkerConfig         `yaml:"workers"`
    WorkerManagement WorkerManagementConfig `yaml:"worker_management"`
}

type ApplicationConfig struct {
    Name        string `yaml:"name"`
    Environment string `yaml:"environment"`
}

type ServerConfig struct {
    Host string `yaml:"host"`
    Port int    `yaml:"port"`
}

type DatabaseConfig struct {
    Host              string `yaml:"host"`
    Port              int    `yaml:"port"`
    User              string `yaml:"user"`
    Password          string `yaml:"-"`
    Name              string `yaml:"name"`
    SSLMode           string `yaml:"ssl_mode"`
    MaxConnections    int32  `yaml:"max_connections"`
    MinConnections    int32  `yaml:"min_connections"`
    ConnectionTimeout string `yaml:"connection_timeout"`
}

type KafkaConfig struct {
    Brokers           []string `yaml:"brokers"`
    Topic             string   `yaml:"topic"`
    Partitions        int      `yaml:"partitions"`
    ReplicationFactor int      `yaml:"replication_factor"`
}

type WorkerConfig struct {
    ID       string `yaml:"id"`
    Host     string `yaml:"host"`
    Port     int    `yaml:"port"`
    MemoryMB int64  `yaml:"memory_mb"`
    Enabled  bool   `yaml:"enabled"`
}

type WorkerManagementConfig struct {
    ConnectionTimeout string `yaml:"connection_timeout"`
    HeartbeatInterval string `yaml:"heartbeat_interval"`
    HeartbeatTimeout  string `yaml:"heartbeat_timeout"`
}