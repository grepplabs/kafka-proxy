package protocol

import (
	"errors"
	"fmt"

	"github.com/grepplabs/kafka-proxy/config"
)

const (
	apiKeyProduce          = 0
	apiKeyFetch            = 1
	apiKeyMetadata         = 3
	apiKeyFindCoordinator  = 10
	apiKeyDescribeCluster  = 60
	apiKeyShareFetch       = 78
	apiKeyShareAcknowledge = 79

	brokersKeyName = "brokers"
	hostKeyName    = "host"
	portKeyName    = "port"
	nodeKeyName    = "node_id"

	coordinatorKeyName  = "coordinator"
	coordinatorsKeyName = "coordinators"

	responseTaggedFieldsKeyName = "response_tagged_fields"

	// NodeEndpoints (KIP-951, https://cwiki.apache.org/confluence/display/KAFKA/KIP-951) is tag 0 of the response
	// tagged fields in both Produce and Fetch
	nodeEndpointsTag = 0
)

// Protocol documentation links are versioned because the redirect from https://kafka.apache.org/protocol does not
// preserve page anchors. Messages that exist in Kafka 3.7 link to the 3.7 page, which only documents versions up to
// 3.7. Newer messages link to the 4.4 page. When adding newer versions, also check https://kafka.apache.org/protocol
// for the current page and anchors.

var (
	metadataResponseSchemaVersions        = createMetadataResponseSchemaVersions()
	findCoordinatorResponseSchemaVersions = createFindCoordinatorResponseSchemaVersions()
	describeClusterResponseSchemaVersions = createDescribeClusterResponseSchemaVersions()

	nodeEndpointsSchema = NewSchema("node_endpoints", &CompactArray{Name: brokersKeyName, Ty: createNodeEndpointSchema()})

	// versions carrying NodeEndpoints, other versions are passed through unmodified
	produceResponseSchemaVersions          = createProduceResponseSchemaVersions()
	fetchResponseSchemaVersions            = createFetchResponseSchemaVersions()
	shareFetchResponseSchemaVersions       = createShareFetchResponseSchemaVersions()
	shareAcknowledgeResponseSchemaVersions = createShareAcknowledgeResponseSchemaVersions()
)

func createMetadataResponseSchemaVersions() []Schema {
	metadataBrokerV0 := NewSchema("metadata_broker_v0",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
	)

	partitionMetadataV0 := NewSchema("partition_metadata_v0",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "partition", Ty: TypeInt32},
		&Mfield{Name: "leader", Ty: TypeInt32},
		&Array{Name: "replicas", Ty: TypeInt32},
		&Array{Name: "isr", Ty: TypeInt32},
	)

	topicMetadataV0 := NewSchema("topic_metadata_v0",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "topic", Ty: TypeStr},
		&Array{Name: "partition_metadata", Ty: partitionMetadataV0},
	)

	metadataResponseV0 := NewSchema("metadata_response_v0",
		&Array{Name: brokersKeyName, Ty: metadataBrokerV0},
		&Array{Name: "topic_metadata", Ty: topicMetadataV0},
	)

	metadataBrokerV1 := NewSchema("metadata_broker_v1",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
		&Mfield{Name: "rack", Ty: TypeNullableStr},
	)

	metadataBrokerSchema9 := NewSchema("metadata_broker_schema9",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeCompactStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
		&Mfield{Name: "rack", Ty: TypeCompactNullableStr},
		&SchemaTaggedFields{"broker_tagged_fields"},
	)

	partitionMetadataV1 := partitionMetadataV0

	partitionMetadataV2 := NewSchema("partition_metadata_v2",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "partition", Ty: TypeInt32},
		&Mfield{Name: "leader", Ty: TypeInt32},
		&Array{Name: "replicas", Ty: TypeInt32},
		&Array{Name: "isr", Ty: TypeInt32},
		&Array{Name: "offline_replicas", Ty: TypeInt32},
	)

	partitionMetadataV7 := NewSchema("partition_metadata_v7",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "partition", Ty: TypeInt32},
		&Mfield{Name: "leader", Ty: TypeInt32},
		&Mfield{Name: "leader_epoch", Ty: TypeInt32},
		&Array{Name: "replicas", Ty: TypeInt32},
		&Array{Name: "isr", Ty: TypeInt32},
		&Array{Name: "offline_replicas", Ty: TypeInt32},
	)

	partitionMetadataSchema9 := NewSchema("partition_metadata_schema9",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "partition", Ty: TypeInt32},
		&Mfield{Name: "leader", Ty: TypeInt32},
		&Mfield{Name: "leader_epoch", Ty: TypeInt32},
		&CompactArray{Name: "replicas", Ty: TypeInt32},
		&CompactArray{Name: "isr", Ty: TypeInt32},
		&CompactArray{Name: "offline_replicas", Ty: TypeInt32},
		&SchemaTaggedFields{Name: "partition_metadata_tagged_fields"},
	)

	topicMetadataV1 := NewSchema("topic_metadata_v1",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "topic", Ty: TypeStr},
		&Mfield{Name: "is_internal", Ty: TypeBool},
		&Array{Name: "partition_metadata", Ty: partitionMetadataV1},
	)

	topicMetadataV2 := NewSchema("topic_metadata_v2",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "topic", Ty: TypeStr},
		&Mfield{Name: "is_internal", Ty: TypeBool},
		&Array{Name: "partition_metadata", Ty: partitionMetadataV2},
	)

	topicMetadataV7 := NewSchema("topic_metadata_v7",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "topic", Ty: TypeStr},
		&Mfield{Name: "is_internal", Ty: TypeBool},
		&Array{Name: "partition_metadata", Ty: partitionMetadataV7},
	)

	topicMetadataV8 := NewSchema("topic_metadata_v8",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "name", Ty: TypeStr},
		&Mfield{Name: "is_internal", Ty: TypeBool},
		&Array{Name: "partition_metadata", Ty: partitionMetadataV7},
		&Mfield{Name: "topic_authorized_operations", Ty: TypeInt32},
	)

	topicMetadataSchema9 := NewSchema("topic_metadata_schema9",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "name", Ty: TypeCompactStr},
		&Mfield{Name: "is_internal", Ty: TypeBool},
		&CompactArray{Name: "partition_metadata", Ty: partitionMetadataSchema9},
		&Mfield{Name: "topic_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: "topic_metadata_tagged_fields"},
	)

	topicMetadataSchema10 := NewSchema("topic_metadata_schema10",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "name", Ty: TypeCompactStr},
		&Mfield{Name: "topic_id", Ty: TypeUuid},
		&Mfield{Name: "is_internal", Ty: TypeBool},
		&CompactArray{Name: "partition_metadata", Ty: partitionMetadataSchema9},
		&Mfield{Name: "topic_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: "topic_metadata_tagged_fields"},
	)

	topicMetadataSchema12 := NewSchema("topic_metadata_schema12",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "name", Ty: TypeCompactNullableStr},
		&Mfield{Name: "topic_id", Ty: TypeUuid},
		&Mfield{Name: "is_internal", Ty: TypeBool},
		&CompactArray{Name: "partition_metadata", Ty: partitionMetadataSchema9},
		&Mfield{Name: "topic_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: "topic_metadata_tagged_fields"},
	)

	metadataResponseV1 := NewSchema("metadata_response_v1",
		&Array{Name: brokersKeyName, Ty: metadataBrokerV1},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&Array{Name: "topic_metadata", Ty: topicMetadataV1},
	)

	metadataResponseV2 := NewSchema("metadata_response_v2",
		&Array{Name: brokersKeyName, Ty: metadataBrokerV1},
		&Mfield{Name: "cluster_id", Ty: TypeNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&Array{Name: "topic_metadata", Ty: topicMetadataV1},
	)

	metadataResponseV3 := NewSchema("metadata_response_v3",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Array{Name: brokersKeyName, Ty: metadataBrokerV1},
		&Mfield{Name: "cluster_id", Ty: TypeNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&Array{Name: "topic_metadata", Ty: topicMetadataV1},
	)

	metadataResponseV4 := metadataResponseV3

	metadataResponseV5 := NewSchema("metadata_response_v5",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Array{Name: brokersKeyName, Ty: metadataBrokerV1},
		&Mfield{Name: "cluster_id", Ty: TypeNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&Array{Name: "topic_metadata", Ty: topicMetadataV2},
	)

	metadataResponseV6 := metadataResponseV5

	metadataResponseV7 := NewSchema("metadata_response_v7",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Array{Name: brokersKeyName, Ty: metadataBrokerV1},
		&Mfield{Name: "cluster_id", Ty: TypeNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&Array{Name: "topic_metadata", Ty: topicMetadataV7},
	)

	metadataResponseV8 := NewSchema("metadata_response_v8",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Array{Name: brokersKeyName, Ty: metadataBrokerV1},
		&Mfield{Name: "cluster_id", Ty: TypeNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&Array{Name: "topic_metadata", Ty: topicMetadataV8},
		&Mfield{Name: "cluster_authorized_operations", Ty: TypeInt32},
	)

	metadataResponseV9 := NewSchema("metadata_response_v9",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: metadataBrokerSchema9},
		&Mfield{Name: "cluster_id", Ty: TypeCompactNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: "topic_metadata", Ty: topicMetadataSchema9},
		&Mfield{Name: "cluster_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: "response_tagged_fields"},
	)

	metadataResponseV10 := NewSchema("metadata_response_v10",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: metadataBrokerSchema9},
		&Mfield{Name: "cluster_id", Ty: TypeCompactNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: "topic_metadata", Ty: topicMetadataSchema10},
		&Mfield{Name: "cluster_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: "response_tagged_fields"},
	)

	metadataResponseV11 := NewSchema("metadata_response_v11",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: metadataBrokerSchema9},
		&Mfield{Name: "cluster_id", Ty: TypeCompactNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: "topic_metadata", Ty: topicMetadataSchema10},
		&SchemaTaggedFields{Name: "response_tagged_fields"},
	)

	metadataResponseV12 := NewSchema("metadata_response_v12",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: metadataBrokerSchema9},
		&Mfield{Name: "cluster_id", Ty: TypeCompactNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: "topic_metadata", Ty: topicMetadataSchema12},
		&SchemaTaggedFields{Name: "response_tagged_fields"},
	)

	metadataResponseV13 := NewSchema("metadata_response_v13",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: metadataBrokerSchema9},
		&Mfield{Name: "cluster_id", Ty: TypeCompactNullableStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: "topic_metadata", Ty: topicMetadataSchema12},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&SchemaTaggedFields{Name: "response_tagged_fields"},
	)

	return []Schema{
		metadataResponseV0,
		metadataResponseV1,
		metadataResponseV2,
		metadataResponseV3,
		metadataResponseV4,
		metadataResponseV5,
		metadataResponseV6,
		metadataResponseV7,
		metadataResponseV8,
		metadataResponseV9,
		metadataResponseV10,
		metadataResponseV11,
		metadataResponseV12,
		metadataResponseV13,
	}
}

func createFindCoordinatorResponseSchemaVersions() []Schema {
	findCoordinatorBrokerV0 := NewSchema("find_coordinator_broker_v0",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
	)

	findCoordinatorBrokerSchema9 := NewSchema("find_coordinator_broker_schema9",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeCompactStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
	)

	findCoordinatorResponseV0 := NewSchema("find_coordinator_response_v0",
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: coordinatorKeyName, Ty: findCoordinatorBrokerV0},
	)

	findCoordinatorResponseV1 := NewSchema("find_coordinator_response_v1",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeNullableStr},
		&Mfield{Name: coordinatorKeyName, Ty: findCoordinatorBrokerV0},
	)

	findCoordinatorResponseV2 := findCoordinatorResponseV1

	findCoordinatorResponseV3 := NewSchema("find_coordinator_response_v3",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: coordinatorKeyName, Ty: findCoordinatorBrokerSchema9},
		&SchemaTaggedFields{Name: "response_tagged_fields"},
	)

	findCoordinatorCoordinatorsSchema4 := NewSchema("find_coordinator_coordinators_schema4",
		&Mfield{Name: "key", Ty: TypeCompactStr},
		&Mfield{Name: coordinatorKeyName, Ty: findCoordinatorBrokerSchema9},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&SchemaTaggedFields{"coordinators_tagged_fields"},
	)
	findCoordinatorResponseV4 := NewSchema("find_coordinator_response_v4",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&CompactArray{Name: coordinatorsKeyName, Ty: findCoordinatorCoordinatorsSchema4},
		&SchemaTaggedFields{Name: "response_tagged_fields"},
	)
	findCoordinatorResponseV5 := findCoordinatorResponseV4
	findCoordinatorResponseV6 := findCoordinatorResponseV5

	return []Schema{findCoordinatorResponseV0, findCoordinatorResponseV1, findCoordinatorResponseV2, findCoordinatorResponseV3, findCoordinatorResponseV4, findCoordinatorResponseV5, findCoordinatorResponseV6}
}

// https://kafka.apache.org/37/design/protocol/#The_Messages_DescribeCluster
func createDescribeClusterResponseSchemaVersions() []Schema {
	describeClusterBrokerV0 := NewSchema("describe_cluster_broker_v0",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeCompactStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
		&Mfield{Name: "rack", Ty: TypeCompactNullableStr},
		&SchemaTaggedFields{Name: "broker_tagged_fields"},
	)

	describeClusterResponseV0 := NewSchema("describe_cluster_response_v0",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "cluster_id", Ty: TypeCompactStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: describeClusterBrokerV0},
		&Mfield{Name: "cluster_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	describeClusterResponseV1 := NewSchema("describe_cluster_response_v1",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "endpoint_type", Ty: TypeInt8},
		&Mfield{Name: "cluster_id", Ty: TypeCompactStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: describeClusterBrokerV0},
		&Mfield{Name: "cluster_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	describeClusterBrokerV2 := NewSchema("describe_cluster_broker_v2",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeCompactStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
		&Mfield{Name: "rack", Ty: TypeCompactNullableStr},
		&Mfield{Name: "is_fenced", Ty: TypeBool},
		&SchemaTaggedFields{Name: "broker_tagged_fields"},
	)

	describeClusterResponseV2 := NewSchema("describe_cluster_response_v2",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "endpoint_type", Ty: TypeInt8},
		&Mfield{Name: "cluster_id", Ty: TypeCompactStr},
		&Mfield{Name: "controller_id", Ty: TypeInt32},
		&CompactArray{Name: brokersKeyName, Ty: describeClusterBrokerV2},
		&Mfield{Name: "cluster_authorized_operations", Ty: TypeInt32},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	return []Schema{describeClusterResponseV0, describeClusterResponseV1, describeClusterResponseV2}
}

// https://kafka.apache.org/37/design/protocol/#The_Messages_Produce
func createProduceResponseSchemaVersions() map[int16]Schema {
	recordErrorV10 := NewSchema("produce_record_error_v10",
		&Mfield{Name: "batch_index", Ty: TypeInt32},
		&Mfield{Name: "batch_index_error_message", Ty: TypeCompactNullableStr},
		&SchemaTaggedFields{Name: "record_error_tagged_fields"},
	)

	partitionResponseV10 := NewSchema("produce_partition_response_v10",
		&Mfield{Name: "index", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "base_offset", Ty: TypeInt64},
		&Mfield{Name: "log_append_time_ms", Ty: TypeInt64},
		&Mfield{Name: "log_start_offset", Ty: TypeInt64},
		&CompactArray{Name: "record_errors", Ty: recordErrorV10},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&SchemaTaggedFields{Name: "partition_response_tagged_fields"},
	)

	produceResponse := func(version string, topicKey Field) Schema {
		topicResponse := NewSchema("produce_topic_response_"+version,
			topicKey,
			&CompactArray{Name: "partition_responses", Ty: partitionResponseV10},
			&SchemaTaggedFields{Name: "topic_response_tagged_fields"},
		)
		return NewSchema("produce_response_"+version,
			&CompactArray{Name: "responses", Ty: topicResponse},
			&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
			&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
		)
	}

	produceResponseV10 := produceResponse("v10", &Mfield{Name: "name", Ty: TypeCompactStr})
	produceResponseV13 := produceResponse("v13", &Mfield{Name: "topic_id", Ty: TypeUuid})

	return map[int16]Schema{10: produceResponseV10, 11: produceResponseV10, 12: produceResponseV10, 13: produceResponseV13}
}

// https://kafka.apache.org/37/design/protocol/#The_Messages_Fetch
func createFetchResponseSchemaVersions() map[int16]Schema {
	abortedTransactionV16 := NewSchema("fetch_aborted_transaction_v16",
		&Mfield{Name: "producer_id", Ty: TypeInt64},
		&Mfield{Name: "first_offset", Ty: TypeInt64},
		&SchemaTaggedFields{Name: "aborted_transaction_tagged_fields"},
	)

	partitionV16 := NewSchema("fetch_partition_v16",
		&Mfield{Name: "partition_index", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "high_watermark", Ty: TypeInt64},
		&Mfield{Name: "last_stable_offset", Ty: TypeInt64},
		&Mfield{Name: "log_start_offset", Ty: TypeInt64},
		&CompactNullableArray{Name: "aborted_transactions", Ty: abortedTransactionV16},
		&Mfield{Name: "preferred_read_replica", Ty: TypeInt32},
		&Mfield{Name: "records", Ty: TypeCompactNullableBytes},
		&SchemaTaggedFields{Name: "partition_tagged_fields"},
	)

	topicV16 := NewSchema("fetch_topic_v16",
		&Mfield{Name: "topic_id", Ty: TypeUuid},
		&CompactArray{Name: "partitions", Ty: partitionV16},
		&SchemaTaggedFields{Name: "topic_tagged_fields"},
	)

	fetchResponseV16 := NewSchema("fetch_response_v16",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "session_id", Ty: TypeInt32},
		&CompactArray{Name: "responses", Ty: topicV16},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	return map[int16]Schema{16: fetchResponseV16, 17: fetchResponseV16, 18: fetchResponseV16}
}

// KIP-951 NodeEndpoints element, arrays of it are named brokers so that modifyMetadataResponse can be applied
func createNodeEndpointSchema() Schema {
	return NewSchema("node_endpoint",
		&Mfield{Name: nodeKeyName, Ty: TypeInt32},
		&Mfield{Name: hostKeyName, Ty: TypeCompactStr},
		&Mfield{Name: portKeyName, Ty: TypeInt32},
		&Mfield{Name: "rack", Ty: TypeCompactNullableStr},
		&SchemaTaggedFields{Name: "node_endpoint_tagged_fields"},
	)
}

func createShareLeaderSchema() Schema {
	return NewSchema("share_leader",
		&Mfield{Name: "leader_id", Ty: TypeInt32},
		&Mfield{Name: "leader_epoch", Ty: TypeInt32},
		&SchemaTaggedFields{Name: "current_leader_tagged_fields"},
	)
}

// https://kafka.apache.org/44/design/protocol/#The_Messages_ShareFetch, the layout is the same for versions 1 and 2,
// version 0 has no acquisition_lock_timeout_ms
func createShareFetchResponseSchemaVersions() map[int16]Schema {
	acquiredRecordsV1 := NewSchema("share_fetch_acquired_records_v1",
		&Mfield{Name: "first_offset", Ty: TypeInt64},
		&Mfield{Name: "last_offset", Ty: TypeInt64},
		&Mfield{Name: "delivery_count", Ty: TypeInt16},
		&SchemaTaggedFields{Name: "acquired_records_tagged_fields"},
	)

	partitionV1 := NewSchema("share_fetch_partition_v1",
		&Mfield{Name: "partition_index", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "acknowledge_error_code", Ty: TypeInt16},
		&Mfield{Name: "acknowledge_error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "current_leader", Ty: createShareLeaderSchema()},
		&Mfield{Name: "records", Ty: TypeCompactNullableBytes},
		&CompactArray{Name: "acquired_records", Ty: acquiredRecordsV1},
		&SchemaTaggedFields{Name: "partition_tagged_fields"},
	)

	topicV1 := NewSchema("share_fetch_topic_v1",
		&Mfield{Name: "topic_id", Ty: TypeUuid},
		&CompactArray{Name: "partitions", Ty: partitionV1},
		&SchemaTaggedFields{Name: "topic_tagged_fields"},
	)

	shareFetchResponseV0 := NewSchema("share_fetch_response_v0",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&CompactArray{Name: "responses", Ty: topicV1},
		&CompactArray{Name: brokersKeyName, Ty: createNodeEndpointSchema()},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	shareFetchResponseV1 := NewSchema("share_fetch_response_v1",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "acquisition_lock_timeout_ms", Ty: TypeInt32},
		&CompactArray{Name: "responses", Ty: topicV1},
		&CompactArray{Name: brokersKeyName, Ty: createNodeEndpointSchema()},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	return map[int16]Schema{0: shareFetchResponseV0, 1: shareFetchResponseV1, 2: shareFetchResponseV1}
}

// https://kafka.apache.org/44/design/protocol/#The_Messages_ShareAcknowledge, versions 0 and 1 have the same layout
func createShareAcknowledgeResponseSchemaVersions() map[int16]Schema {
	partitionV1 := NewSchema("share_acknowledge_partition_v1",
		&Mfield{Name: "partition_index", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "current_leader", Ty: createShareLeaderSchema()},
		&SchemaTaggedFields{Name: "partition_tagged_fields"},
	)

	topicV1 := NewSchema("share_acknowledge_topic_v1",
		&Mfield{Name: "topic_id", Ty: TypeUuid},
		&CompactArray{Name: "partitions", Ty: partitionV1},
		&SchemaTaggedFields{Name: "topic_tagged_fields"},
	)

	shareAcknowledgeResponseV1 := NewSchema("share_acknowledge_response_v1",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&CompactArray{Name: "responses", Ty: topicV1},
		&CompactArray{Name: brokersKeyName, Ty: createNodeEndpointSchema()},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	shareAcknowledgeResponseV2 := NewSchema("share_acknowledge_response_v2",
		&Mfield{Name: "throttle_time_ms", Ty: TypeInt32},
		&Mfield{Name: "error_code", Ty: TypeInt16},
		&Mfield{Name: "error_message", Ty: TypeCompactNullableStr},
		&Mfield{Name: "acquisition_lock_timeout_ms", Ty: TypeInt32},
		&CompactArray{Name: "responses", Ty: topicV1},
		&CompactArray{Name: brokersKeyName, Ty: createNodeEndpointSchema()},
		&SchemaTaggedFields{Name: responseTaggedFieldsKeyName},
	)

	return map[int16]Schema{0: shareAcknowledgeResponseV1, 1: shareAcknowledgeResponseV1, 2: shareAcknowledgeResponseV2}
}

func modifyMetadataResponse(decodedStruct *Struct, fn config.NetAddressMappingFunc) error {
	if decodedStruct == nil {
		return errors.New("decoded struct must not be nil")
	}
	if fn == nil {
		return errors.New("net address mapper must not be nil")
	}
	brokersArray, ok := decodedStruct.Get(brokersKeyName).([]interface{})
	if !ok {
		return errors.New("brokers list not found")
	}
	for _, brokerElement := range brokersArray {
		broker := brokerElement.(*Struct)
		host, ok := broker.Get(hostKeyName).(string)
		if !ok {
			return errors.New("broker.host not found")
		}
		port, ok := broker.Get(portKeyName).(int32)
		if !ok {
			return errors.New("broker.port not found")
		}
		nodeId, ok := broker.Get(nodeKeyName).(int32)
		if !ok {
			return errors.New("broker.node_id not found")
		}

		if host == "" && port <= 0 {
			continue
		}

		newHost, newPort, err := fn(host, port, nodeId)
		if err != nil {
			return err
		}
		if host != newHost {
			err := broker.Replace(hostKeyName, newHost)
			if err != nil {
				return err
			}
		}
		if port != newPort {
			err = broker.Replace(portKeyName, newPort)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func modifyFindCoordinatorResponse(decodedStruct *Struct, fn config.NetAddressMappingFunc) error {
	if decodedStruct == nil {
		return errors.New("decoded struct must not be nil")
	}
	if fn == nil {
		return errors.New("net address mapper must not be nil")
	}
	coordinators := decodedStruct.Get(coordinatorsKeyName)
	if coordinators != nil {
		coordinatorsArray, ok := coordinators.([]interface{})
		if !ok {
			return errors.New("coordinators list not found")
		}
		for _, coordinatorElement := range coordinatorsArray {
			coordinatorStruct := coordinatorElement.(*Struct)
			if err := modifyCoordinator(coordinatorStruct, fn); err != nil {
				return err
			}
		}
		return nil
	} else {
		return modifyCoordinator(decodedStruct, fn)
	}
}

func modifyCoordinator(decodedStruct *Struct, fn config.NetAddressMappingFunc) error {
	coordinator, ok := decodedStruct.Get(coordinatorKeyName).(*Struct)
	if !ok {
		return errors.New("coordinator not found")
	}
	host, ok := coordinator.Get(hostKeyName).(string)
	if !ok {
		return errors.New("coordinator.host not found")
	}
	port, ok := coordinator.Get(portKeyName).(int32)
	if !ok {
		return errors.New("coordinator.port not found")
	}
	nodeId, ok := coordinator.Get(nodeKeyName).(int32)
	if !ok {
		return errors.New("coordinator.node_id not found")
	}

	if host == "" && port <= 0 {
		return nil
	}

	newHost, newPort, err := fn(host, port, nodeId)
	if err != nil {
		return err
	}
	if host != newHost {
		err := coordinator.Replace(hostKeyName, newHost)
		if err != nil {
			return err
		}
	}
	if port != newPort {
		err = coordinator.Replace(portKeyName, int32(newPort))
		if err != nil {
			return err
		}
	}
	return nil
}

type ResponseModifier interface {
	Apply(resp []byte) ([]byte, error)
}

type modifyResponseFunc func(decodedStruct *Struct, fn config.NetAddressMappingFunc) error

type responseModifier struct {
	schema                Schema
	modifyResponseFunc    modifyResponseFunc
	netAddressMappingFunc config.NetAddressMappingFunc
}

func (f *responseModifier) Apply(resp []byte) ([]byte, error) {
	decodedStruct, err := DecodeSchema(resp, f.schema)
	if err != nil {
		return nil, err
	}
	err = f.modifyResponseFunc(decodedStruct, f.netAddressMappingFunc)
	if err != nil {
		return nil, err
	}
	return EncodeSchema(decodedStruct, f.schema)
}

// nodeEndpointsResponseModifier rewrites the NodeEndpoints tagged field of Produce and Fetch responses
type nodeEndpointsResponseModifier struct {
	schema                Schema
	netAddressMappingFunc config.NetAddressMappingFunc
}

func (f *nodeEndpointsResponseModifier) Apply(resp []byte) ([]byte, error) {
	decodedStruct, err := DecodeSchema(resp, f.schema)
	if err != nil {
		return nil, err
	}
	taggedFields, ok := decodedStruct.Get(responseTaggedFieldsKeyName).([]rawTaggedField)
	if !ok {
		return nil, errors.New("response tagged fields not found")
	}
	for i := range taggedFields {
		if taggedFields[i].tag != nodeEndpointsTag {
			continue
		}
		nodeEndpoints, err := DecodeSchema(taggedFields[i].data, nodeEndpointsSchema)
		if err != nil {
			return nil, err
		}
		if err = modifyMetadataResponse(nodeEndpoints, f.netAddressMappingFunc); err != nil {
			return nil, err
		}
		taggedFields[i].data, err = EncodeSchema(nodeEndpoints, nodeEndpointsSchema)
		if err != nil {
			return nil, err
		}
		return EncodeSchema(decodedStruct, f.schema)
	}
	// brokers send NodeEndpoints only on leadership errors
	return resp, nil
}

// shareResponseModifier rewrites NodeEndpoints of ShareFetch and ShareAcknowledge responses, where it is a regular field
type shareResponseModifier struct {
	schema                Schema
	netAddressMappingFunc config.NetAddressMappingFunc
}

func (f *shareResponseModifier) Apply(resp []byte) ([]byte, error) {
	decodedStruct, err := DecodeSchema(resp, f.schema)
	if err != nil {
		return nil, err
	}
	if nodeEndpoints, ok := decodedStruct.Get(brokersKeyName).([]interface{}); ok && len(nodeEndpoints) == 0 {
		return resp, nil
	}
	if err = modifyMetadataResponse(decodedStruct, f.netAddressMappingFunc); err != nil {
		return nil, err
	}
	return EncodeSchema(decodedStruct, f.schema)
}

func GetResponseModifier(apiKey int16, apiVersion int16, addressMappingFunc config.NetAddressMappingFunc) (ResponseModifier, error) {
	switch apiKey {
	case apiKeyProduce:
		if schema, ok := produceResponseSchemaVersions[apiVersion]; ok {
			return &nodeEndpointsResponseModifier{schema: schema, netAddressMappingFunc: addressMappingFunc}, nil
		}
		return nil, nil
	case apiKeyFetch:
		if schema, ok := fetchResponseSchemaVersions[apiVersion]; ok {
			return &nodeEndpointsResponseModifier{schema: schema, netAddressMappingFunc: addressMappingFunc}, nil
		}
		return nil, nil
	case apiKeyShareFetch:
		if schema, ok := shareFetchResponseSchemaVersions[apiVersion]; ok {
			return &shareResponseModifier{schema: schema, netAddressMappingFunc: addressMappingFunc}, nil
		}
		return nil, nil
	case apiKeyShareAcknowledge:
		if schema, ok := shareAcknowledgeResponseSchemaVersions[apiVersion]; ok {
			return &shareResponseModifier{schema: schema, netAddressMappingFunc: addressMappingFunc}, nil
		}
		return nil, nil
	case apiKeyDescribeCluster:
		// unlike Metadata, unknown versions are passed through so that newer clients keep working
		if int(apiVersion) >= len(describeClusterResponseSchemaVersions) {
			return nil, nil
		}
		return newResponseModifier(apiKey, apiVersion, addressMappingFunc, describeClusterResponseSchemaVersions, modifyMetadataResponse)
	case apiKeyMetadata:
		return newResponseModifier(apiKey, apiVersion, addressMappingFunc, metadataResponseSchemaVersions, modifyMetadataResponse)
	case apiKeyFindCoordinator:
		return newResponseModifier(apiKey, apiVersion, addressMappingFunc, findCoordinatorResponseSchemaVersions, modifyFindCoordinatorResponse)
	default:
		return nil, nil
	}
}

func newResponseModifier(apiKey int16, apiVersion int16, netAddressMappingFunc config.NetAddressMappingFunc, schemas []Schema, modifyResponseFunc modifyResponseFunc) (ResponseModifier, error) {
	schema, err := getResponseSchema(apiKey, apiVersion, schemas)
	if err != nil {
		return nil, err
	}
	return &responseModifier{
		schema:                schema,
		modifyResponseFunc:    modifyResponseFunc,
		netAddressMappingFunc: netAddressMappingFunc,
	}, nil
}

func getResponseSchema(apiKey, apiVersion int16, schemas []Schema) (Schema, error) {
	if apiVersion < 0 || int(apiVersion) >= len(schemas) {
		return nil, fmt.Errorf("Unsupported response schema version %d for key %d ", apiVersion, apiKey)
	}
	return schemas[apiVersion], nil
}
