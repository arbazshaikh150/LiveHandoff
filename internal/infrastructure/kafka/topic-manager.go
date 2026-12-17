package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"

	kafka "github.com/segmentio/kafka-go"
)

type TopicManager struct {
	client            *kafka.Client
	replicationFactor int
}

func NewTopicManager(
	client *kafka.Client,
	replicationFactor int,
) *TopicManager {

	return &TopicManager{
		client:            client,
		replicationFactor: replicationFactor,
	}
}

func (m *TopicManager) EnsureTopic(
	ctx context.Context,
	topic string,
) error {

	// 1. Fetch topic metadata.
	meta, err := m.client.Metadata(
		ctx,
		&kafka.MetadataRequest{
			Topics: []string{topic},
		},
	)

	if err != nil {
		return err
	}

	// 2. Verify whether the topic already exists.
	exists, err := m.check(meta, topic)
	if err != nil {
		return err
	}

	if exists {
		return nil
	}

	// 3. Find the Kafka controller.
	if meta.Controller.Host == "" ||
		meta.Controller.Port <= 0 {

		return fmt.Errorf(
			"Kafka controller unavailable",
		)
	}

	controller := net.JoinHostPort(
		meta.Controller.Host,
		strconv.Itoa(meta.Controller.Port),
	)

	// 4. Request topic creation.
	result, err := m.client.CreateTopics(
		ctx,
		&kafka.CreateTopicsRequest{
			Addr: kafka.TCP(controller),
			Topics: []kafka.TopicConfig{
				{
					Topic: topic,
					NumPartitions: 1,
					ReplicationFactor: m.replicationFactor,
				},
			},
		},
	)

	if err != nil {
		return err
	}

	// 5. Handle individual topic errors.
	topicErr, ok := result.Errors[topic]

	if ok &&
		topicErr != nil &&
		!errors.Is(
			topicErr,
			kafka.TopicAlreadyExists,
		) {
		return topicErr
	}

	// 6. Fetch metadata again.
	meta, err = m.client.Metadata(
		ctx,
		&kafka.MetadataRequest{
			Topics: []string{topic},
		},
	)

	if err != nil {
		return err
	}
	// 7. Verify the actual topic readiness.
	exists, err = m.check(meta, topic)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf(
			"topic %s not visible yet",
			topic,
		)
	}
	return nil
}

func (m *TopicManager) check(
	meta *kafka.MetadataResponse,
	topic string,
) (bool, error) {

	for _, t := range meta.Topics {
		if t.Name != topic {
			continue
		}
		if errors.Is(
			t.Error,
			kafka.UnknownTopicOrPartition,
		) {
			return false, nil
		}
		if t.Error != nil {
			return false, t.Error
		}
		// Validate partition count.
		if len(t.Partitions) != 1 {
			return false, fmt.Errorf(
				"topic %s: expected one partition, got %d",
				topic,
				len(t.Partitions),
			)
		}

		partition := t.Partitions[0]
		if partition.Error != nil {
			return false, partition.Error
		}

		// Validate partition and replication factor.
		if partition.ID != 0 ||
			len(partition.Replicas) != m.replicationFactor {
			return false, fmt.Errorf(
				"topic %s: unexpected partition or replication factor",
				topic,
			)
		}

		// Verify leader and in-sync replicas.
		if partition.Leader.Host == "" ||
			partition.Leader.Port <= 0 ||
			len(partition.Isr) == 0 {
			return false, fmt.Errorf(
				"topic %s: partition leader/ISR not ready",
				topic,
			)
		}
		return true, nil
	}

	return false, nil
}
