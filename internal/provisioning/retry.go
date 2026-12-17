package provisioning

import (
	"math/rand"
	"time"
)
// This randomness is commonly called jitter
func RetryDelay(retryCount int) time.Duration {

	if retryCount < 0 {
		retryCount = 0
	}

	if retryCount > 4 {
		retryCount = 4
	}

	delay := 5 * time.Second *
		time.Duration(1<<retryCount)

	if delay > time.Minute {
		delay = time.Minute
	}

	return delay/2 +
		time.Duration(
			rand.Int63n(int64(delay/2)+1),
		)
}
