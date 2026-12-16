package provisioning

type Session struct {
    ID               int64
    WorkerID         string
    RequiredRAMBytes int64

    Status           string
    KafkaStatus      string
    WorkerStatus     string

    ReservationHeld  bool
    RetryCount       int
}