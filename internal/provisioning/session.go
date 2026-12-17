package provisioning

import "fmt"

const (
    Creating = "CREATING"
    Active   = "ACTIVE"

    Pending = "PENDING"
    Ready   = "READY"

    DefaultRAMBytes int64 = 64 * 1024 * 1024
)

type Session struct {
    ID               int64
    WorkerID         string
    WorkerURL        string

    RequiredRAMBytes int64
    ReservedRAMBytes int64

    Status           string
    KafkaStatus      string
    WorkerStatus     string

    ReservationHeld  bool
    RetryCount       int
}

func (s Session) Topic() string {
    return fmt.Sprintf("livehandoff-%d", s.ID)
}

func (s Session) OperationID() string {
    return fmt.Sprintf("create-%d", s.ID)
}