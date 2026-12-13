package main

import (
    "context"
    "log"

    "livehandoff/internal/bootstrap"
)

func main() {

    ctx := context.Background()

    if err := bootstrap.RunGateway(ctx); err != nil {
        log.Fatal(err)
    }
}