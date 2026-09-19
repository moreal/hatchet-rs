//! `WorkflowService` requests are declared without a proto package but are
//! built from `v1` types; both halves must compile together and round-trip.

use std::collections::HashMap;

use hatchet_proto::prost::Message;
use hatchet_proto::{root, v1};

#[test]
fn bulk_trigger_request_round_trips_with_its_v1_types() {
    let request = root::BulkTriggerWorkflowRequest {
        workflows: vec![v1::TriggerWorkflowRequest {
            name: "dev_agent-run".to_string(),
            input: r#"{"repo":"hatchet-rs"}"#.to_string(),
            child_index: Some(2),
            priority: Some(3),
            desired_worker_labels: HashMap::from([(
                "os".to_string(),
                v1::DesiredWorkerLabels {
                    str_value: Some("macos".to_string()),
                    required: Some(true),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }],
    };

    let bytes = request.encode_to_vec();
    let decoded = root::BulkTriggerWorkflowRequest::decode(bytes.as_slice()).unwrap();

    assert_eq!(decoded, request);
    assert!(!bytes.is_empty());
}

#[cfg(feature = "server")]
#[test]
fn server_modules_exist_behind_the_server_feature() {
    use std::any::type_name;
    struct Nothing;
    assert!(
        type_name::<root::dispatcher_server::DispatcherServer<Nothing>>()
            .contains("DispatcherServer")
    );
    assert!(
        type_name::<root::events_service_server::EventsServiceServer<Nothing>>()
            .contains("EventsServiceServer")
    );
    assert!(
        type_name::<root::workflow_service_server::WorkflowServiceServer<Nothing>>()
            .contains("WorkflowServiceServer")
    );
    assert!(
        type_name::<v1::admin_service_server::AdminServiceServer<Nothing>>()
            .contains("AdminServiceServer")
    );
}
